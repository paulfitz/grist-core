import { MapWithTTL } from "app/common/AsyncCreate";
import { isAffirmative } from "app/common/gutil";
import {
  DocStatus, DocWorkerInfo, DocWorkerRegistration, IDocWorkerMap,
} from "app/server/lib/DocWorkerMap";
import { readLoadIntervalMs } from "app/server/lib/docWorkerSettings";
import log from "app/server/lib/log";
import { checkPermitKey, formatPermitKey, IPermitStore, Permit } from "app/server/lib/Permit";

import { promisifyAll } from "bluebird";
import chunk from "lodash/chunk";
import { createClient, Multi, RedisClient } from "redis";
import Redlock from "redlock";
import { v4 as uuidv4 } from "uuid";

promisifyAll(RedisClient.prototype);
promisifyAll(Multi.prototype);

// Max time for which we will hold a lock, by default.  In milliseconds.
const LOCK_TIMEOUT = 3000;

// How long do checksums stored in redis last.  In milliseconds.
// Should be long enough to allow S3 to reach consistency with very high probability.
// Consistency failures shorter than this interval will be detectable, failures longer
// than this interval will not be detectable.
const CHECKSUM_TTL_MSEC = 24 * 60 * 60 * 1000;  // 24 hours

// How long do permits stored in redis last, in milliseconds.
const PERMIT_TTL_MSEC = 1 * 60 * 1000;  // 1 minute

// Default doc worker group.
const DEFAULT_GROUP = "default";

// Document hashes cleared per round trip.
const UNLINK_BATCH = 500;

// How many times to retry claiming a document before giving up.
const ASSIGN_ATTEMPTS = 10;

// Picks a worker from a by-load sorted set, favoring the least loaded. The caller supplies the
// random number, since Redis seeds math.random the same way every time.
const PICK_BY_LOAD_LUA = `
local function pickByLoad(key, rand)
  local workers = redis.call("ZRANGE", key, 0, -1, "WITHSCORES")
  if #workers == 0 then return nil end
  local weights = {}
  local sum = 0
  for i = 2, #workers, 2 do
    local weight = 1 - tonumber(workers[i])
    if weight < 0 then weight = 0 end
    table.insert(weights, weight)
    sum = sum + weight
  end
  if sum == 0 then
    local idx = math.floor(rand * (#workers / 2)) + 1
    return workers[(idx - 1) * 2 + 1]
  end
  local target = rand * sum
  local acc = 0
  for i = 1, #workers, 2 do
    acc = acc + weights[(i + 1) / 2]
    if target <= acc then return workers[i] end
  end
  return nil
end
`;

// An assignment holds only while its worker is registered with the same incarnation, so a removed
// or restarted worker's assignments lapse without being deleted.
const CURRENT_LUA = `
local function current(docKey)
  local raw = redis.call("HGET", docKey, "docWorker")
  if not raw then return nil end
  local w = cjson.decode(raw)
  local workerKey = "worker-" .. w.id
  if redis.call("EXISTS", workerKey) == 0 then return nil end
  local inc = redis.call("HGET", workerKey, "incarnation") or ""
  if inc ~= (w.incarnation or "") then return nil end
  return raw
end
`;

// Looks up a document's worker, assigning one if there is none, atomically and with no lock.
// KEYS: doc hash, doc checksum, doc group.
// ARGV: doc id, preferred worker id or "", "1" to weigh by load, random number in [0, 1),
//   checksum ttl in seconds, "1" to only read.
// Returns {1, docWorker, isActive, checksum} if assigned, {2, ..., warnGroup} if newly assigned,
// {0} if only reading and unassigned, {-1} if the preferred worker is unavailable, {-2} if no
// worker is available, {-3} if the chosen worker has no contact info.
const ASSIGN_SCRIPT = PICK_BY_LOAD_LUA + CURRENT_LUA + `
local raw = current(KEYS[1])
if raw then
  return {1, raw, redis.call("HGET", KEYS[1], "isActive"), redis.call("GET", KEYS[2]) or "null"}
end
if ARGV[6] == "1" then return {0} end

local candidate = nil
local group = nil
local warnGroup = ""
if ARGV[2] ~= "" then
  if redis.call("SISMEMBER", "workers-available", ARGV[2]) == 0 then return {-1} end
  candidate = ARGV[2]
else
  group = redis.call("GET", KEYS[3]) or "default"
  local rand = tonumber(ARGV[4])
  if ARGV[3] == "1" then
    candidate = pickByLoad("workers-available-by-load-" .. group, rand)
  else
    -- Not SRANDMEMBER, which would make the script non-deterministic before its writes.
    local members = redis.call("SMEMBERS", "workers-available-" .. group)
    if #members > 0 then candidate = members[math.floor(rand * #members) + 1] end
  end
  if not candidate then
    warnGroup = group
    local members = redis.call("SMEMBERS", "workers-available")
    if #members > 0 then candidate = members[math.floor(rand * #members) + 1] end
  end
  if not candidate then return {-2} end
end

local fields = redis.call("HGETALL", "worker-" .. candidate)
if #fields == 0 then
  -- Listed as available with no registration. Drop it, so that retries look elsewhere.
  redis.call("SREM", "workers-available", candidate)
  if group then
    redis.call("SREM", "workers-available-" .. group, candidate)
    redis.call("ZREM", "workers-available-by-load-" .. group, candidate)
  end
  return {-3}
end
local info = {}
for i = 1, #fields, 2 do info[fields[i]] = fields[i + 1] end
local docWorker = cjson.encode(info)
local checksum = redis.call("GET", KEYS[2]) or "null"
redis.call("DEL", KEYS[1])
redis.call("HSET", KEYS[1], "docWorker", docWorker, "isActive", "true")
redis.call("SETEX", KEYS[2], ARGV[5], checksum)
redis.call("SADD", "worker-" .. candidate .. "-docs", ARGV[1])
return {2, docWorker, "true", checksum, warnGroup}
`;

type AssignReply = [number, string?, string?, string?, string?];

// Registers a worker. A new incarnation drops the previous one's document set and returns it.
// ARGV: worker id, incarnation or "", group or "", then hash field/value pairs.
// Returns {previous incarnation or "", previous incarnation's docs}.
const ADD_SCRIPT = `
local workerKey = "worker-" .. ARGV[1]
local previous = redis.call("HGET", workerKey, "incarnation") or ""
local stale = {}
if previous ~= ARGV[2] then
  stale = redis.call("SMEMBERS", workerKey .. "-docs")
  redis.call("DEL", workerKey .. "-docs")
end
redis.call("DEL", workerKey)
redis.call("HSET", workerKey, unpack(ARGV, 4))
redis.call("SADD", "workers", ARGV[1])
if ARGV[3] ~= "" then redis.call("SET", workerKey .. "-group", ARGV[3]) end
return {previous, stale}
`;

// Deregisters a worker, unless given an incarnation it is not registered as.
// ARGV: worker id, "1" to check the incarnation, incarnation.
// Returns nil on a mismatch, else {removed incarnation or "", docs}.
const REMOVE_SCRIPT = `
local id = ARGV[1]
local workerKey = "worker-" .. id
local inc = redis.call("HGET", workerKey, "incarnation")
if ARGV[2] == "1" and inc ~= ARGV[3] then return nil end
local group = redis.call("GET", workerKey .. "-group") or "default"
redis.call("SREM", "workers-available", id)
redis.call("SREM", "workers-available-" .. group, id)
redis.call("ZREM", "workers-available-by-load-" .. group, id)
local docs = redis.call("SMEMBERS", workerKey .. "-docs")
redis.call("DEL", workerKey, workerKey .. "-docs", workerKey .. "-group", workerKey .. "-alive")
redis.call("SREM", "workers", id)
return {inc or "", docs}
`;

// Clears document hashes that still name the given incarnation.
// KEYS: doc hashes. ARGV: worker id, incarnation or "".
const FREE_SCRIPT = `
local freed = 0
for i = 1, #KEYS do
  local raw = redis.call("HGET", KEYS[i], "docWorker")
  if raw then
    local w = cjson.decode(raw)
    if w.id == ARGV[1] and (w.incarnation or "") == ARGV[2] then
      redis.call("UNLINK", KEYS[i])
      freed = freed + 1
    end
  end
end
return freed
`;

// How long a worker's word that it is running lasts, kept here rather than taken from callers,
// the claim being this map's to keep. Several turns of the timer that reports it, since a worker
// briefly too busy to report has not gone anywhere. Read when needed rather than at load, since
// settings are not in place until a server starts.
function _aliveTtlSeconds(): number {
  return Math.ceil(readLoadIntervalMs() * 5 / 1000);
}

/**
 * Read one reply out of a pipeline's results. A failed command leaves an Error in the array where
 * its reply would have been, which a positional read would otherwise take for a value.
 */
function reply(value: unknown): unknown {
  return value instanceof Error ? null : value;
}

class DummyDocWorkerMap implements IDocWorkerMap {
  private _worker?: DocWorkerInfo;
  private _available: boolean = false;
  private _elections = new MapWithTTL<string, string>(1);  // default ttl never used
  private _permitStores = new Map<string, IPermitStore>();

  public async getDocWorker(docId: string) {
    if (!this._worker) { throw new Error("no workers"); }
    return { docMD5: "unknown", docWorker: this._worker, isActive: true };
  }

  public async assignDocWorker(docId: string) {
    if (!this._worker || !this._available) { throw new Error("no workers"); }
    return { docMD5: "unknown", docWorker: this._worker, isActive: true };
  }

  public async getDocWorkerOrAssign(docId: string, workerId: string): Promise<DocStatus> {
    if (!this._worker || !this._available) { throw new Error("no workers"); }
    if (this._worker.id !== workerId) { throw new Error("worker not known"); }
    return { docMD5: "unknown", docWorker: this._worker, isActive: true };
  }

  public async updateDocStatus(docId: string, checksum: string) {
    // nothing to do
  }

  public async addWorker(info: DocWorkerInfo): Promise<void> {
    this._worker = info;
  }

  public async removeWorker(workerId: string, incarnation?: string): Promise<number | null> {
    if (incarnation !== undefined &&
      (this._worker?.id !== workerId || this._worker.incarnation !== incarnation)) { return null; }
    this._worker = undefined;
    return 0;
  }

  public async getRegisteredWorkers(): Promise<DocWorkerRegistration[]> {
    // Nothing registers anywhere without Redis, and callers check for it before asking.
    throw new Error("getRegisteredWorkers is not answerable without redis");
  }

  public async getRegisteredWorkerCount(): Promise<number> {
    return this._worker ? 1 : 0;
  }

  public async setWorkerAvailability(workerId: string, available: boolean): Promise<void> {
    this._available = available;
  }

  public async setWorkerLoad(workerInfo: DocWorkerInfo, load: number): Promise<void> {
    // nothing to do
  }

  public async recordWorkerAlive(workerId: string): Promise<void> {
    // nothing to do
  }

  public async isWorkerAlive(workerId: string): Promise<boolean> {
    // The only worker there is, and it is this process, which is running.
    return this._worker?.id === workerId;
  }

  public async isWorkerRegistered(workerInfo: DocWorkerInfo): Promise<boolean> {
    return Promise.resolve(true);
  }

  public async releaseAssignment(workerId: string, docId: string): Promise<void> {
    // nothing to do
  }

  public async getAssignments(workerId: string): Promise<string[]> {
    return [];
  }

  public getPermitStore(prefix: string, defaultTtlMs?: number): IPermitStore {
    let store = this._permitStores.get(prefix);
    if (store) { return store; }
    const _permits = new MapWithTTL<string, string>(defaultTtlMs || PERMIT_TTL_MSEC);
    store = {
      async setPermit(permit: Permit, ttlMs?: number): Promise<string> {
        const key = formatPermitKey(uuidv4(), prefix);
        if (ttlMs) {
          _permits.setWithCustomTTL(key, JSON.stringify(permit), ttlMs);
        } else {
          _permits.set(key, JSON.stringify(permit));
        }
        return key;
      },
      async getPermit(key: string): Promise<Permit | null> {
        const result = _permits.get(key);
        return result ? JSON.parse(result) : null;
      },
      async removePermit(key: string): Promise<void> {
        _permits.delete(key);
      },
      async close(): Promise<void> {
        _permits.clear();
      },
      getKeyPrefix() {
        return formatPermitKey("", prefix);
      },
    };
    this._permitStores.set(prefix, store);
    return store;
  }

  public async close(): Promise<void> {
    await Promise.all([...this._permitStores.values()].map(store => store.close()));
    this._permitStores.clear();
    this._elections.clear();
  }

  public async getElection(name: string, durationInMs: number): Promise<string | null> {
    if (this._elections.get(name)) { return null; }
    const key = uuidv4();
    this._elections.setWithCustomTTL(name, key, durationInMs);
    return key;
  }

  public async removeElection(name: string, electionKey: string): Promise<void> {
    if (this._elections.get(name) === electionKey) {
      this._elections.delete(name);
    }
  }

  public async updateChecksum(family: string, key: string, checksum: string) {
    // nothing to do
  }

  public async getChecksum(family: string, key: string) {
    return null;
  }

  public async getWorkerGroup(workerId: string): Promise<string | null> {
    return null;
  }

  public async getDocGroup(docId: string): Promise<string | null> {
    return null;
  }

  public async updateDocGroup(docId: string, docGroup: string): Promise<void> {
    // nothing to do
  }

  public async removeDocGroup(docId: string): Promise<void> {
    // nothing to do
  }

  public getRedisClient() {
    return null;
  }
}

/**
 * Manage the relationship between document and workers.  Backed by Redis.
 * Can also assign workers to "groups" for serving particular documents.
 * Keys used:
 *   workers - the set of known active workers, identified by workerId
 *   workers-available - the set of workers available for assignment (a subset of the workers set)
 *   workers-available-{group} - the set of workers available for a given group
 *   workers-available-by-load-{group} - the set of workers available for a given group, sorted by load
 *   worker-{workerId} - a hash of contact information for a worker
 *   worker-{workerId}-docs - a set of docs assigned to a worker, identified by docId
 *   worker-{workerId}-group - if set, marks the worker as serving a particular group
 *   worker-{workerId}-alive - the worker's word that it is running, expiring if it stops saying
 *   doc-${docId} - a hash containing (JSON serialized) DocStatus fields, other than docMD5. It
 *     holds only while worker-{id} exists with the same incarnation.
 *   doc-${docId}-checksum - the docs docMD5, or 'null' if docMD5 is null
 *   doc-${docId}-group - if set, marks the doc as to be served by workers in a given group
 *
 * Assignments of documents to workers can end abruptly at any time.  Clients
 * should be prepared to retry if a worker is not responding or denies that a document
 * is assigned to it.
 *
 * A worker serves a particular group when it is told to, with GRIST_WORKER_GROUP, and otherwise
 * serves the group called "default".
 */
export class DocWorkerMap implements IDocWorkerMap {
  private _client: RedisClient;
  private _clients: RedisClient[];
  private _redlock: Redlock;

  constructor(_clients?: RedisClient[], private _options?: {
    permitMsec?: number
  }) {
    this._clients = _clients || [createClient(process.env.REDIS_URL)];
    this._redlock = new Redlock(this._clients);
    this._client = this._clients[0]!;
    this._client.on("error", err => log.warn(`DocWorkerMap: redisClient error`, String(err)));
    this._client.on("end", () => log.warn(`DocWorkerMap: redisClient connection closed`));
    this._client.on("reconnecting", () => log.warn(`DocWorkerMap: redisClient reconnecting`));
  }

  public async addWorker(info: DocWorkerInfo): Promise<void> {
    log.info(`DocWorkerMap.addWorker ${info.id}`);
    const fields = Object.entries(info).flatMap(([key, value]) => value === undefined ? [] : [key, String(value)]);
    const [previous, stale] = await this._client.evalAsync(ADD_SCRIPT, 0,
      info.id, info.incarnation ?? "", info.group ?? "", ...fields) as [string, string[]];
    await this._freeDocs(info.id, previous, stale);
  }

  /**
   * Removes the worker, returning how many of its document assignments were cleared (possibly 0).
   * Given an incarnation, removes nothing and returns null if the worker is not registered as it.
   */
  public async removeWorker(workerId: string, incarnation?: string): Promise<number | null> {
    log.info(`DocWorkerMap.removeWorker ${workerId}${incarnation === undefined ? "" : ` ${incarnation}`}`);
    const result = await this._client.evalAsync(REMOVE_SCRIPT, 0,
      workerId, incarnation === undefined ? "0" : "1", incarnation ?? "") as [string, string[]] | null;
    if (!result) { return null; }
    const [removed, docs] = result;
    return this._freeDocs(workerId, removed, docs);
  }

  public async getRegisteredWorkerCount(): Promise<number> {
    // scard, not smembers: this is asked on behalf of an installation that is told how many
    // servers it runs and nothing further, so the ids are not fetched in the first place.
    return await this._client.scardAsync("workers");
  }

  public async getRegisteredWorkers(): Promise<DocWorkerRegistration[]> {
    // A stable order from one call to the next, with worker-2 ahead of worker-10.
    const byWorkerId = new Intl.Collator(undefined, { numeric: true });
    const workerIds = (await this._client.smembersAsync("workers")).sort(byWorkerId.compare);

    // Two passes, each one round trip, rather than a few round trips per worker. Availability
    // needs the group, which only the first pass knows, so it cannot be folded into one.
    const details = this._client.multi();
    for (const workerId of workerIds) {
      details.hgetall(`worker-${workerId}`);
      // Read rather than taken from the registration, this key being what availability is
      // keyed by below.
      details.get(`worker-${workerId}-group`);
      details.scard(`worker-${workerId}-docs`);
      details.exists(`worker-${workerId}-alive`);
    }
    // Replies come back flat, in the order queued, so they regroup into the four per worker.
    const results = await details.execAsync() ?? [];
    const perWorker = chunk(results.map(reply), 4) as
      [DocWorkerInfo | null, string | null, number | null, number | null][];

    const found = workerIds.flatMap((workerId, i) => {
      const [info, group, docCount, alive] = perWorker[i] ?? [];
      // A worker can deregister between the two reads, leaving an id with nothing behind it.
      return info ? [{ workerId, info, group, docCount, alive }] : [];
    });

    // The by-load set rather than `workers-available-${group}`. Membership means the same in both,
    // and this one carries the load as well, so availability and load come of a single read.
    const availability = this._client.multi();
    for (const w of found) {
      availability.zscore(`workers-available-by-load-${w.group || DEFAULT_GROUP}`, w.workerId);
    }
    const scores = (await availability.execAsync() ?? []).map(reply) as (string | null)[];

    return found.map((w, i) => {
      const score = scores[i];
      return {
        info: w.group ? { ...w.info, group: w.group } : w.info,
        // Absent from the set means unavailable, so there is no load to report either.
        available: score != null,
        load: score == null ? undefined : parseFloat(score),
        assignmentCount: w.docCount ?? 0,
        alive: Boolean(w.alive),
      };
    });
  }

  public async setWorkerAvailability(workerId: string, available: boolean): Promise<void> {
    log.info(`DocWorkerMap.setWorkerAvailability ${workerId} ${available}`);
    const group = await this._client.getAsync(`worker-${workerId}-group`) || DEFAULT_GROUP;
    if (available) {
      const docWorker = await this._client.hgetallAsync(`worker-${workerId}`) as DocWorkerInfo | null;
      if (!docWorker) { throw new Error("no doc worker contact info available"); }
      // TODO: remove `workers-available-${group}`.
      await this._client.saddAsync(`workers-available-${group}`, workerId);
      await this._client.zaddAsync(
        `workers-available-by-load-${group}`,
        0.0,
        workerId,
      );

      // If we're not assigned exclusively to a group, add this worker also to the general
      // pool of workers.
      if (!docWorker.group) {
        await this._client.saddAsync("workers-available", workerId);
      }
    } else {
      await this._client.sremAsync("workers-available", workerId);
      // TODO: remove `workers-available-${group}`.
      await this._client.sremAsync(`workers-available-${group}`, workerId);
      await this._client.zremAsync(`workers-available-by-load-${group}`, workerId);
    }
  }

  public async recordWorkerAlive(workerId: string): Promise<void> {
    await this._client.setexAsync(`worker-${workerId}-alive`, _aliveTtlSeconds(), "1");
  }

  public async isWorkerAlive(workerId: string): Promise<boolean> {
    return Boolean(await this._client.existsAsync(`worker-${workerId}-alive`));
  }

  /**
   * What a worker says about itself, in one round trip. Load does nothing where the worker is not
   * in the available set. Taken as the worker saying that it is running, as well.
   *
   * Note: This method should only be called by the worker.
   */
  public async setWorkerLoad(workerInfo: DocWorkerInfo, load: number): Promise<void> {
    log.rawDebug("DocWorkerMap.setWorkerLoad", {
      workerId: workerInfo.id,
      load,
    });
    const group = workerInfo.group || DEFAULT_GROUP;
    const op = this._client.multi();
    op.setex(`worker-${workerInfo.id}-alive`, _aliveTtlSeconds(), "1");
    // The "XX" argument means only update the key if it exists.
    op.zadd(`workers-available-by-load-${group}`, "XX", load, workerInfo.id);
    // A pipeline reports a failure in its replies, and one that did not run as nothing.
    const replies = await op.execAsync();
    if (!replies) { throw new Error("worker report was not applied"); }
    const failure = replies.find(result => result instanceof Error);
    if (failure) { throw failure; }
  }

  public async isWorkerRegistered(workerInfo: DocWorkerInfo): Promise<boolean> {
    const group = workerInfo.group || DEFAULT_GROUP;
    // TODO: replace with `workers-available-by-load-${group}`.
    return Boolean(await this._client.sismemberAsync(`workers-available-${group}`, workerInfo.id));
  }

  public async releaseAssignment(workerId: string, docId: string): Promise<void> {
    const op = this._client.multi();
    op.del(`doc-${docId}`);
    op.srem(`worker-${workerId}-docs`, docId);
    await op.execAsync();
  }

  public async getAssignments(workerId: string): Promise<string[]> {
    return this._client.smembersAsync(`worker-${workerId}-docs`);
  }

  /**
   * Defined by IDocWorkerMap.
   *
   * Looks up which DocWorker is responsible for this docId.
   * Responsibility could change at any time after this call, so it
   * should be treated as a hint, and clients should be prepared to be
   * refused and need to retry.
   */
  public async getDocWorker(docId: string): Promise<DocStatus | null> {
    const reply = await this._runAssignScript(docId, undefined, true);
    return reply[0] === 1 ? this._docStatusFromReply(reply) : null;
  }

  /**
   *
   * Defined by IDocWorkerMap.
   *
   * Assigns a DocWorker to this docId if one is not yet assigned.
   * Note that the assignment could be unmade at any time after this
   * call if the worker dies, is brought down, or for other potential
   * reasons in the future such as migration of individual documents
   * between workers.
   *
   * A preferred doc worker can be specified, which will be assigned
   * if no assignment is already made.
   *
   * For the special docId "import", return a potential assignment.
   * It will be up to the doc worker to assign the eventually
   * created document, if desired.
   *
   */
  public async assignDocWorker(docId: string, workerId?: string): Promise<DocStatus> {
    log.info(`DocWorkerMap.assignDocWorker ${docId} ${String(workerId)}`);
    if (docId === "import") {
      // Nothing is written, so nothing needs locking.
      const _workerId = await this._getAvailableWorkerId(DEFAULT_GROUP);
      if (!_workerId) { throw new Error("no doc worker available"); }
      const docWorker = await this._client.hgetallAsync(`worker-${_workerId}`) as DocWorkerInfo | null;
      if (!docWorker) { throw new Error("no doc worker contact info available"); }
      log.info(`DocWorkerMap.assignDocWorker ${docId} assigned to ${docWorker.id}`);
      return {
        docMD5: null,
        docWorker,
        isActive: false,
      };
    }

    for (let attempt = 0; attempt < ASSIGN_ATTEMPTS; attempt++) {
      const reply = await this._runAssignScript(docId, workerId, false);
      switch (reply[0]) {
        case 1: {
          const docStatus = this._docStatusFromReply(reply);
          log.info(`DocWorkerMap.assignDocWorker ${docId} already assigned to ${docStatus.docWorker.id}`);
          return docStatus;
        }
        case 2: {
          if (reply[4]) {
            // A worker from any group was used, which softens misconfiguration but can hide it.
            log.warn(`DocWorkerMap.assignDocWorker ${docId} found no workers for group ${reply[4]}`);
          }
          const docStatus = this._docStatusFromReply(reply);
          log.info(`DocWorkerMap.assignDocWorker ${docId} assigned to ${docStatus.docWorker.id}`);
          return docStatus;
        }
        case -1: throw new Error(`worker ${workerId} not known or not available`);
        case -2: throw new Error("no doc workers available");
        case -3:
          // The script dropped a worker listed as available with no registration. Pick again.
          if (workerId) { throw new Error("no doc worker contact info available"); }
          continue;
      }
    }
    throw new Error(`could not assign a worker to ${docId}`);
  }

  /**
   *
   * Defined by IDocWorkerMap.
   *
   * Assigns a specific DocWorker to this docId if one is not yet assigned.
   *
   */
  public async getDocWorkerOrAssign(docId: string, workerId: string): Promise<DocStatus> {
    return this.assignDocWorker(docId, workerId);
  }

  public async updateDocStatus(docId: string, checksum: string): Promise<void> {
    return this.updateChecksum("doc", docId, checksum);
  }

  public async updateChecksum(family: string, key: string, checksum: string) {
    await this._client.setexAsync(`${family}-${key}-checksum`, CHECKSUM_TTL_MSEC / 1000.0, checksum);
  }

  public async getChecksum(family: string, key: string) {
    const checksum = await this._client.getAsync(`${family}-${key}-checksum`);
    return checksum === "null" ? null : checksum;
  }

  public getPermitStore(prefix: string, defaultTtlMs?: number): IPermitStore {
    const permitMsec = defaultTtlMs || (this._options?.permitMsec) || PERMIT_TTL_MSEC;
    const client = this._client;
    return {
      async setPermit(permit: Permit, ttlMs?: number): Promise<string> {
        const key = formatPermitKey(uuidv4(), prefix);
        // seems like only integer seconds are supported?
        const duration = ttlMs || permitMsec;
        await client.setexAsync(key, Math.ceil(duration / 1000.0), JSON.stringify(permit));
        return key;
      },
      async getPermit(key: string): Promise<Permit | null> {
        if (!checkPermitKey(key, prefix)) { throw new Error("permit could not be read"); }
        const result = await client.getAsync(key);
        return result && JSON.parse(result);
      },
      async removePermit(key: string): Promise<void> {
        if (!checkPermitKey(key, prefix)) { throw new Error("permit could not be read"); }
        await client.delAsync(key);
      },
      async close() {
        // nothing to do
      },
      getKeyPrefix() {
        return formatPermitKey("", prefix);
      },
    };
  }

  public async close(): Promise<void> {
    for (const cli of this._clients || []) {
      await cli.quitAsync();
    }
  }

  public async getElection(name: string, durationInMs: number): Promise<string | null> {
    // Could use "set nx" for election, but redis docs don't encourage that any more,
    // favoring redlock:
    //   https://redis.io/commands/setnx#design-pattern-locking-with-codesetnxcode
    const redisKey = `nomination-${name}`;
    const lock = await this._redlock.lock(`${redisKey}-lock`, LOCK_TIMEOUT);
    try {
      if (await this._client.getAsync(redisKey) !== null) { return null; }
      const electionKey = uuidv4();
      // seems like only integer seconds are supported?
      await this._client.setexAsync(redisKey, Math.ceil(durationInMs / 1000.0), electionKey);
      return electionKey;
    } finally {
      await lock.unlock();
    }
  }

  public async removeElection(name: string, electionKey: string): Promise<void> {
    const redisKey = `nomination-${name}`;
    const lock = await this._redlock.lock(`${redisKey}-lock`, LOCK_TIMEOUT);
    try {
      const current = await this._client.getAsync(redisKey);
      if (current === electionKey) {
        await this._client.delAsync(redisKey);
      } else if (current !== null) {
        throw new Error("could not remove election");
      }
    } finally {
      await lock.unlock();
    }
  }

  public async getWorkerGroup(workerId: string): Promise<string | null> {
    return this._client.getAsync(`worker-${workerId}-group`);
  }

  public async getDocGroup(docId: string): Promise<string | null> {
    return this._client.getAsync(`doc-${docId}-group`);
  }

  public async updateDocGroup(docId: string, docGroup: string): Promise<void> {
    await this._client.setAsync(`doc-${docId}-group`, docGroup);
  }

  public async removeDocGroup(docId: string): Promise<void> {
    await this._client.delAsync(`doc-${docId}-group`);
  }

  public getRedisClient(): RedisClient {
    return this._client;
  }

  private async _runAssignScript(docId: string, workerId: string | undefined, readOnly: boolean) {
    return await this._client.evalAsync(ASSIGN_SCRIPT, 3,
      `doc-${docId}`, `doc-${docId}-checksum`, `doc-${docId}-group`,
      docId, workerId ?? "",
      isAffirmative(process.env.GRIST_EXPERIMENTAL_WORKER_ASSIGNMENT) ? "1" : "0",
      Math.random(), Math.ceil(CHECKSUM_TTL_MSEC / 1000.0), readOnly ? "1" : "0",
    ) as AssignReply;
  }

  private _docStatusFromReply(reply: AssignReply): DocStatus {
    const [, docWorker, isActive, checksum] = reply;
    return {
      docWorker: JSON.parse(docWorker!),
      isActive: JSON.parse(isActive!),
      // Redis cannot store a null value, so it is kept as 'null', which matches no MD5.
      docMD5: checksum === "null" ? null : checksum ?? null,
    };
  }

  /**
   * Clears document hashes that still name the given incarnation, returning how many. Their
   * assignments have already lapsed, so a failure only leaves keys behind, and is not thrown.
   */
  private async _freeDocs(workerId: string, incarnation: string, docIds: string[]): Promise<number> {
    let freed = 0;
    try {
      for (let i = 0; i < docIds.length; i += UNLINK_BATCH) {
        const keys = docIds.slice(i, i + UNLINK_BATCH).map(docId => `doc-${docId}`);
        freed += await this._client.evalAsync(FREE_SCRIPT, keys.length, ...keys, workerId, incarnation);
      }
    } catch (err) {
      log.warn(`DocWorkerMap: left ${docIds.length - freed} document hashes of ${workerId}: ${err}`);
    }
    return freed;
  }

  /**
   * Returns the ID of an available worker or `null` if no workers are
   * available.
   *
   * If `GRIST_EXPERIMENTAL_WORKER_ASSIGNMENT` is set, selection will be
   * biased towards workers with lower load. Otherwise, selection will
   * be random.
   */
  private async _getAvailableWorkerId(group: string): Promise<string | null> {
    // TODO: Make weighted random selection the default and remove feature flag.
    if (isAffirmative(process.env.GRIST_EXPERIMENTAL_WORKER_ASSIGNMENT)) {
      return await this._getAvailableWorkerIdByLoad(group);
    } else {
      return await this._client.srandmemberAsync(`workers-available-${group}`);
    }
  }

  /**
   * Returns the ID of an available worker or `null` if no workers are
   * available.
   *
   * Workers are chosen using weighted random selection, where weights are
   * the complement of the load on a worker (`0.0` to `1.0` inclusive).
   */
  private async _getAvailableWorkerIdByLoad(group: string): Promise<string | null> {
    log.debug(`DocWorkerMap._getAvailableWorkerIdByLoad ${group}`);
    const script = PICK_BY_LOAD_LUA + "return pickByLoad(KEYS[1], tonumber(ARGV[1]))";
    const keyCountAndValues = [1, `workers-available-by-load-${group}`];
    const args = [Math.random()];
    log.debug(`DocWorkerMap._getAvailableWorkerIdByLoad random value is ${args[0]}`);
    return await this._client.evalAsync(
      script,
      ...keyCountAndValues,
      ...args,
    );
  }
}

// If we don't have redis available and use a DummyDocWorker, it should be a singleton.
let dummyDocWorkerMap: DummyDocWorkerMap | null = null;

export function getDocWorkerMap(): IDocWorkerMap {
  if (process.env.REDIS_URL) {
    log.info("Creating Redis-based DocWorker");
    return new DocWorkerMap();
  } else {
    log.info("Creating local/dummy DocWorker");
    dummyDocWorkerMap = dummyDocWorkerMap || new DummyDocWorkerMap();
    return dummyDocWorkerMap;
  }
}
