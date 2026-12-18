


// ==================== CHAT-SERVER.JS ====================
// VERSION: 4.6.2-STABILITY-HARDENED
// - Mempertahankan seluruh fitur & protokol pesan v4.6.1
// - Perbaikan stabilitas:
//   [S1] Melonggarkan ambang _errorCount & tidak memblokir seluruh DO karena error ringan
//   [S2] Menjadikan cache memori (_storageCache, _userIndex, _multyState) sumber utama & menjaga D1 tetap aman
//   [S3] Menjadikan _withLock lebih tangguh terhadap timeout/re-entry & menjaga cleanup pada finally
//   [S4] Menyelaraskan timer (_scheduleSaveNoimgCache / _scheduleSaveColorCache) dengan _trackTimeout
//   [S5] Memperketat validasi & pembersihan state saat disconnect / restore / pending events

const C = {
  MAX_SEATS: 45,
  MAX_GLOBAL_CONNECTIONS: 150,
  MAX_MESSAGE_SIZE: 500000,
  NUMBER_INTERVAL_MS: 15 * 60 * 1000,
  MAX_NUMBER: 6,
  LOCK_TIMEOUT: 5000,
  USER_JOIN_LOCK_TIMEOUT: 10000,
  ROOM_LOCK_TIMEOUT: 15000,
  GLOBAL_LOCK_TIMEOUT: 20000,
  JOIN_COOLDOWN_MS: 800,
  CACHE_LOAD_TIMEOUT: 15000,
  MAX_PENDING_EVENTS: 100,
  MAX_EVENT_QUEUE_SIZE: 50,
  PROCESS_BATCH_SIZE: 50,
  PROCESS_MAX_TIME_MS: 100,
  ERROR_RESET_INTERVAL_MS: 60000,
  MAX_ERROR_COUNT: 60,
  RATE_LIMIT_MAX: 250,
  RATE_LIMIT_WINDOW_MS: 60000,
  MAX_RESTORE_ATTEMPTS: 2,
  RESTORE_RETRY_DELAY_MS: 1500,
  MULTY_MIN_MS: 10 * 1000,
  MULTY_MAX_MS: 60 * 1000,
  MAX_MULTY_NUMBER: 9999,
  HISTORY_LIMIT: 100,
  HISTORY_MAX_AGE_MS: 3 * 60 * 60 * 1000,
  ORPHAN_CLEANUP_GRACE_MS: 60000,
  ORPHAN_WS_MIN_AGE_MS: 60000,
  // RESTORE FIX
  D1_QUERY_TIMEOUT_MS: 5000,
  RESTORE_TOTAL_TIMEOUT_MS: 25000,
  RESTORE_BATCH_SIZE: 10,
  RESTORE_WS_TIMEOUT_MS: 3000,
  PENDING_PROCESS_TIMEOUT_MS: 3000,
  WS_MSG_TIMEOUT_MS: 12000,
  // FIX v4.5.9
  MAX_WS_MSG_QUEUE: 50,
  JOIN_COOLDOWN_TTL_MS: 60000,
  HISTORY_COLLISION_MAX: 100,
  // FIX v4.6.0
  D1_WRITE_TIMEOUT_MS: 5000,
  D1_DELETE_TIMEOUT_MS: 5000,
  HISTORY_TIMEOUT_MS: 5000,
  BROADCAST_BATCH_YIELD: 4,
  MULTY_HISTORY_TIMEOUT_MS: 3000,
  // FIX v4.6.1
  CACHE_SAVE_DEBOUNCE_MS: 250,
  // Realtime point persistence debounce
  POINT_SAVE_DEBOUNCE_MS: 180,
};

const ROOMS = [
  "LowCard", "Quiz", "General", "BESTIES", "Sweet Memories", "Noxxeliverothcifsa", "Lounge Talk",
  "Happy Vibes", "LOVE BIRDS", "Desi Mahal", "Relax & Chat",
  "The Chatter Room"
];

const ROOMS_SET = new Set(ROOMS);
const TABLE_NAME = 'chat_data';
const TABLE_MULTY = 'chat_multy';

const DEFAULT_MULTY_ROOM = "Gacor";

const DEFAULT_MULTY_COLOR = "6";
const DEFAULT_MULTY_TEXT_COLOR = "5";

const K_CHAT = (room) => `chat_multy_${room}`;
const K_NUMBER = (room) => `number_${room}`;
const K_INDEX = (room) => `index_${room}`;
const K_RUNNING = (room) => `multy_running_${room}`;
const K_MULTY_NOIMG_CACHE = 'multy_noimg_cache';
const K_MULTY_COLOR_CACHE = 'multy_color_cache';
const K_HISTORY_TABLE = (room) => `chat_history_${String(room).replace(/[^a-zA-Z0-9_]/g, '_')}`;

const _wsCleanupState = new WeakMap();

function _withTimeout(promise, ms, label = 'operation') {
  let timer = null;
  const timeoutPromise = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} timeout after ${ms}ms`)), ms);
  });
  return Promise.race([
    Promise.resolve().then(() => promise),
    timeoutPromise
  ]).finally(() => {
    if (timer) {
      clearTimeout(timer);
      timer = null;
    }
  });
}

function _parseColorVal(v, def) {
  if (v === undefined || v === null || v === "") return def;
  const n = parseInt(v, 10);
  return isNaN(n) ? def : n;
}

function _normalizeChatWhitespace(value) {
  if (value === undefined || value === null) return "";

  return String(value)
    // Hapus karakter Unicode tak terlihat / filler yang dapat dipakai untuk spam.
    .replace(/[\u00AD\u115F\u1160\u17B4\u17B5\u180E\u200B-\u200F\u202A-\u202E\u2060-\u206F\u2800\u3164\uFEFF\uFFA0]/gu, "")
    // Satukan semua whitespace (termasuk tab dan baris baru) menjadi satu spasi.
    .replace(/\s+/gu, " ")
    .trim();
}

function _safeStringify(obj) {
  try {
    return JSON.stringify(obj);
  } catch (e) {
    return null;
  }
}

export class ChatServer {
  constructor(state, env) {
    try {
      this.state = state || null;
      this.env = env || null;
      this.ctx = state || null;
      this.closing = false;
      this.isDestroyed = false;
      this._startTime = Date.now();
      this._restored = false;
      this._restoreDone = false;
      this._restoreFailed = false;
      this._restorePromise = null;
      this._restoreStartTime = Date.now();
      this._restoreAttempts = 0;

      this._pendingEvents = [];
      this._isRestoring = false;
      this._eventQueue = [];
      this._processingQueue = false;
      this._processingPending = false;

      this._restoreRemovedSeats = [];
      this._hasBroadcastRemoveKursi = new Set();

      this.wsSet = new Set();
      this.userConnections = new Map();
      this.roomClients = new Map();
      this.wsActiveMulti = new Map();

      this._userIndex = new Map();
      this._userNoimgCache = new Map();
      this._userColorCache = new Map();
      this._noimgSaveTimer = null;
      this._colorSaveTimer = null;

      this._globalLocks = new Map();
      this._roomLocks = new Map();
      this._roomWriteLocks = new Map();
      this._userJoinLock = new Map();
      this._kursiLocks = new Map();
      this._wsLock = null;

      this._joinCooldown = new Map();

      this.currentNumber = 1;
      this._isNumberUpdating = false;
      this._numberUpdateStart = null;

      this._multyState = new Map();
      this._multyRestored = false;

      this._historyTableReady = new Set();
      this._historyTableFailed = new Set();

      this._requestCount = 0;
      this._lastResetTime = Date.now();
      this._lastRequestDecay = Date.now();
      this._circuitOpen = false;
      this._errorCount = 0;
      this._lastErrorReset = Date.now();
      this._reconnectAttempts = new Map();
      this._allTimers = new Set();
      this._pointSaveTimers = new Map();
      this._pendingPointSaves = new Map();
      this._pointSaveChains = new Map();

      this._onlineUsersCache = null;
      this._onlineUsersCacheTime = 0;
      this._roomCountsCache = null;
      this._roomCountsCacheTime = 0;

      if (!env || !env.DB) {
        this.db = null;
        this._storageCache = { roomsData: {}, currentNumber: 1 };
        this._cacheInitialized = true;
        this._restored = true;
        this._restoreDone = true;
        this._restoreFailed = true;
        for (const room of ROOMS) {
          this.roomClients.set(room, new Set());
        }
        return;
      }

      this.db = env.DB;

      this._storageCache = {
        roomsData: {},
        currentNumber: 1
      };
      this._cacheInitialized = false;
      this._cacheLoading = false;
      this._cacheLoadingPromise = null;
      this._cacheLoadAttempts = 0;

      for (const room of ROOMS) {
        this.roomClients.set(room, new Set());
      }

      this._restorePromise = this._restoreWithRetry();

      this._restorePromise
        .then(() => {})
        .catch(() => {});

    } catch (e) {
      this._restored = true;
      this._restoreDone = true;
      this._isRestoring = false;
      this._storageCache = { roomsData: {}, currentNumber: 1 };
      this._cacheInitialized = true;
      this.currentNumber = 1;
      this._restoreFailed = true;
      this.closing = false;
      this.isDestroyed = false;
      this._restoreRemovedSeats = [];
      this._hasBroadcastRemoveKursi = new Set();
      this.wsSet = new Set();
      this.userConnections = new Map();
      this.roomClients = new Map();
      this.wsActiveMulti = new Map();
      this._userIndex = new Map();
      this._userNoimgCache = new Map();
      this._userColorCache = new Map();
      this._noimgSaveTimer = null;
      this._colorSaveTimer = null;
      this._allTimers = new Set();
      this._pointSaveTimers = new Map();
      this._pendingPointSaves = new Map();
      this._pointSaveChains = new Map();
      this._pendingEvents = [];
      this._eventQueue = [];
      this.db = null;
      this._onlineUsersCache = null;
      this._onlineUsersCacheTime = 0;
      this._roomCountsCache = null;
      this._roomCountsCacheTime = 0;
      this._multyState = new Map();
      this._multyRestored = false;
      this._historyTableReady = new Set();
      this._historyTableFailed = new Set();
      this._globalLocks = new Map();
      this._roomLocks = new Map();
      this._roomWriteLocks = new Map();
      this._userJoinLock = new Map();
      this._kursiLocks = new Map();
      this._joinCooldown = new Map();
      for (const room of ROOMS) {
        this.roomClients.set(room, new Set());
      }
    }
  }

  // ============================================================
  // HELPER: Timer tracking & cleanup [L1]
  // ============================================================
  _trackTimeout(fn, delayMs) {
    if (this.isDestroyed || this.closing) return null;
    if (!this._allTimers) this._allTimers = new Set();
    let id = null;
    id = setTimeout(() => {
      if (this._allTimers && id !== null) {
        this._allTimers.delete(id);
      }
      if (this.isDestroyed || this.closing) return;
      try {
        const res = fn();
        if (res && typeof res.catch === 'function') {
          res.catch(() => {});
        }
      } catch (e) {}
    }, Math.max(0, delayMs || 0));
    this._allTimers.add(id);
    return id;
  }

  _cleartrackedTimeout(id) {
    if (id !== null && id !== undefined) {
      try { clearTimeout(id); } catch (e) {}
      try { this._allTimers?.delete(id); } catch (e) {}
    }
  }

  async _flushPendingPointSaves() {
    try {
      const timers = this._pointSaveTimers || new Map();
      for (const id of timers.values()) this._cleartrackedTimeout(id);
      timers.clear();

      const pending = Array.from((this._pendingPointSaves || new Map()).values());
      this._pendingPointSaves?.clear();

      // Tunggu penulisan yang sudah berjalan agar nilai terakhir ditulis sesudahnya.
      const running = Array.from((this._pointSaveChains || new Map()).values());
      if (running.length) await Promise.allSettled(running);

      if (this.db && pending.length) {
        await Promise.allSettled(pending.map(item =>
          this._savePoint(item.roomName, item.seatNumber, item.pointData)
        ));
      }
    } catch (e) {}
  }

  _clearAllTimers() {
    if (this._pointSaveTimers) {
      for (const id of this._pointSaveTimers.values()) {
        this._cleartrackedTimeout(id);
      }
      this._pointSaveTimers.clear();
    }
    if (this._noimgSaveTimer) {
      try { clearTimeout(this._noimgSaveTimer); } catch (e) {}
      try { this._allTimers?.delete(this._noimgSaveTimer); } catch (e) {}
      this._noimgSaveTimer = null;
    }
    if (this._colorSaveTimer) {
      try { clearTimeout(this._colorSaveTimer); } catch (e) {}
      try { this._allTimers?.delete(this._colorSaveTimer); } catch (e) {}
      this._colorSaveTimer = null;
    }
    if (this._allTimers) {
      for (const id of this._allTimers) {
        try { clearTimeout(id); } catch (e) {}
      }
      this._allTimers.clear();
    }
  }

  // ============================================================
  // HELPER: attachment WS & konsistensi room/user [L6]
  // ============================================================
  _getWsRoom(ws) {
    return ws?.room || ws?.roomname || ws?._room || null;
  }

  _getWsUsername(ws) {
    return ws?.username || ws?._username || null;
  }

  _getAttachment(ws) {
    try {
      return ws?.deserializeAttachment?.() || {};
    } catch (e) {
      return {};
    }
  }

  _setAttachment(ws, att) {
    try {
      ws?.serializeAttachment?.(att || {});
    } catch (e) {}
  }

  _addMultiUserToAttachment(ws, username) {
    if (!ws || !username) return;
    try {
      const att = this._getAttachment(ws);
      if (!Array.isArray(att.multiUsers)) att.multiUsers = [];
      if (!att.multiUsers.includes(username)) att.multiUsers.push(username);
      att.username = att.username || username;
      this._setAttachment(ws, att);
    } catch (e) {}
  }

  _removeMultiUserFromAttachment(ws, username) {
    if (!ws || !username) return;
    try {
      const att = this._getAttachment(ws);
      if (Array.isArray(att.multiUsers)) {
        att.multiUsers = att.multiUsers.filter(u => u !== username);
      }
      this._setAttachment(ws, att);
    } catch (e) {}
  }

  _getMultiUsersFromAttachment(ws) {
    try {
      const att = this._getAttachment(ws);
      if (Array.isArray(att.multiUsers)) return att.multiUsers;
      if (att.username) return [att.username];
      return [];
    } catch (e) {
      return [];
    }
  }

  async _withLock(lockMap, key, fn, timeout = C.LOCK_TIMEOUT) {
    if (!lockMap || !key) {
      return await fn();
    }
    if (this.isDestroyed || this.closing) {
      return null;
    }

    const token = Symbol('lock_' + String(key));
    const start = Date.now();
    let acquired = false;

    while (lockMap.has(key) && (Date.now() - start) < timeout) {
      if (this.isDestroyed || this.closing) {
        return null;
      }
      await new Promise(resolve => setTimeout(resolve, 5 + Math.random() * 15));
    }

    if (lockMap.has(key)) {
      return null;
    }

    lockMap.set(key, token);
    acquired = true;
    try {
      return await fn();
    } finally {
      if (acquired && lockMap.get(key) === token) {
        lockMap.delete(key);
      }
    }
  }

  _getMultyState(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    let st = this._multyState.get(r);
    if (!st) {
      st = {
        chatList: [],
        index: 0,
        running: false,
        numberNext: 1,
        loopTimer: null,
        tickRunning: false,
      };
      this._multyState.set(r, st);
    }
    return st;
  }

  _getRunningRooms() {
    const out = [];
    for (const [room, st] of this._multyState) {
      if (st.running) out.push(room);
    }
    return out;
  }

  _isAnyMultyRunning() {
    for (const st of this._multyState.values()) {
      if (st.running) return true;
    }
    return false;
  }

  _rebuildUserIndex() {
    try {
      this._userIndex = new Map();
      const roomsData = this._storageCache?.roomsData || {};
      for (const [roomName, roomBucket] of Object.entries(roomsData)) {
        if (!roomBucket?.seat) continue;
        for (const [seatStr, seatData] of Object.entries(roomBucket.seat)) {
          if (seatData?.namauser) {
            const seatNum = parseInt(seatStr, 10);
            if (!isNaN(seatNum)) {
              this._userIndex.set(seatData.namauser, {
                room: roomName,
                seat: seatNum,
                isMulti: seatData.isMulti === true
              });
            }
          }
        }
      }
    } catch (e) {
      this._userIndex = new Map();
    }
  }

  _setUserIndex(username, room, seat, isMulti) {
    if (!username) return;
    try {
      this._userIndex.set(username, { room, seat, isMulti: isMulti === true });
    } catch (e) {}
  }

  _removeUserIndex(username) {
    if (!username) return;
    try { this._userIndex.delete(username); } catch (e) {}
  }

  _findUserInCacheOnly(username) {
    try {
      if (!username) return null;
      const cached = this._userIndex?.get(username);
      if (cached) {
        const roomBucket = this._storageCache?.roomsData?.[cached.room];
        const seatData = roomBucket?.seat?.[cached.seat];
        if (seatData?.namauser === username) {
          return {
            room: cached.room,
            seat: cached.seat,
            isMulti: seatData.isMulti === true
          };
        }
      }
      return null;
    } catch (e) {
      return null;
    }
  }

  // ============================================================
  // NOIMG CACHE [L4 + S4]
  // ============================================================
  async _saveUserNoimgCache() {
    try {
      if (!this.db) return false;
      const obj = {};
      for (const [username, noimg] of this._userNoimgCache) {
        obj[username] = noimg;
      }
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_MULTY_NOIMG_CACHE, JSON.stringify(obj)).run(),
        C.D1_WRITE_TIMEOUT_MS,
        'saveNoimgCache'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  _scheduleSaveNoimgCache() {
    if (this.isDestroyed || this.closing) return;
    if (this._noimgSaveTimer) {
      this._cleartrackedTimeout(this._noimgSaveTimer);
      this._noimgSaveTimer = null;
    }
    this._noimgSaveTimer = this._trackTimeout(async () => {
      this._noimgSaveTimer = null;
      await this._saveUserNoimgCache();
    }, C.CACHE_SAVE_DEBOUNCE_MS);
  }

  async _loadUserNoimgCache() {
    try {
      if (!this.db) return false;
      const row = await _withTimeout(
        this.db
          .prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
          .bind(K_MULTY_NOIMG_CACHE)
          .first(),
        C.D1_QUERY_TIMEOUT_MS,
        'loadNoimgCache'
      );

      if (!row?.value) return false;

      let obj = null;
      try { obj = JSON.parse(row.value); } catch (e) {}
      if (!obj || typeof obj !== 'object') return false;

      this._userNoimgCache = new Map();
      for (const [username, noimg] of Object.entries(obj)) {
        const n = parseInt(noimg, 10);
        if (!isNaN(n) && n > 0) {
          this._userNoimgCache.set(username, n);
        }
      }
      return true;
    } catch (e) {
      return false;
    }
  }

  async _setUserNoimgCache(username, noimg) {
    if (!username) return;
    try {
      const n = parseInt(noimg, 10);
      const prev = this._userNoimgCache.get(username);
      if (!isNaN(n) && n > 0) {
        if (prev === n) return;
        this._userNoimgCache.set(username, n);
        this._scheduleSaveNoimgCache();
      } else if (this._userNoimgCache.delete(username)) {
        this._scheduleSaveNoimgCache();
      }
    } catch (e) {}
  }

  async _deleteUserNoimgCache(username) {
    if (!username) return;
    try {
      if (this._userNoimgCache.delete(username)) {
        this._scheduleSaveNoimgCache();
      }
    } catch (e) {}
  }

  // ============================================================
  // COLOR CACHE [L4 + S4]
  // ============================================================
  async _saveUserColorCache() {
    try {
      if (!this.db) return false;
      const obj = {};
      for (const [username, c] of this._userColorCache) {
        obj[username] = c;
      }
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_MULTY_COLOR_CACHE, JSON.stringify(obj)).run(),
        C.D1_WRITE_TIMEOUT_MS,
        'saveColorCache'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  _scheduleSaveColorCache() {
    if (this.isDestroyed || this.closing) return;
    if (this._colorSaveTimer) {
      this._cleartrackedTimeout(this._colorSaveTimer);
      this._colorSaveTimer = null;
    }
    this._colorSaveTimer = this._trackTimeout(async () => {
      this._colorSaveTimer = null;
      await this._saveUserColorCache();
    }, C.CACHE_SAVE_DEBOUNCE_MS);
  }

  async _loadUserColorCache() {
    try {
      if (!this.db) return false;
      const row = await _withTimeout(
        this.db
          .prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
          .bind(K_MULTY_COLOR_CACHE)
          .first(),
        C.D1_QUERY_TIMEOUT_MS,
        'loadColorCache'
      );

      if (!row?.value) return false;

      let obj = null;
      try { obj = JSON.parse(row.value); } catch (e) {}
      if (!obj || typeof obj !== 'object') return false;

      this._userColorCache = new Map();
      for (const [username, c] of Object.entries(obj)) {
        if (!c || typeof c !== 'object') continue;
        const color = (c.color !== undefined && c.color !== null && c.color !== "")
          ? String(c.color) : null;
        const textColor = (c.textColor !== undefined && c.textColor !== null && c.textColor !== "")
          ? String(c.textColor) : null;
        if (color !== null || textColor !== null) {
          this._userColorCache.set(username, { color, textColor });
        }
      }
      return true;
    } catch (e) {
      return false;
    }
  }

  async _setUserColorCache(username, color, textColor) {
    if (!username) return;
    try {
      const cStr = (color !== undefined && color !== null && color !== "") ? String(color) : null;
      const tStr = (textColor !== undefined && textColor !== null && textColor !== "") ? String(textColor) : null;

      const prev = this._userColorCache.get(username);

      if (!prev) {
        this._userColorCache.set(username, { color: cStr, textColor: tStr });
        this._scheduleSaveColorCache();
        return;
      }

      if (prev.color === cStr && prev.textColor === tStr) {
        return;
      }

      this._userColorCache.set(username, { color: cStr, textColor: tStr });
      this._scheduleSaveColorCache();
    } catch (e) {}
  }

  async _deleteUserColorCache(username) {
    if (!username) return;
    try {
      if (this._userColorCache.delete(username)) {
        this._scheduleSaveColorCache();
      }
    } catch (e) {}
  }

  async _ensureAlarm() {
    if (this.isDestroyed || this.closing) return;
    try {
      if (!this.ctx || !this.ctx.storage) return;
      if (typeof this.ctx.storage.setAlarm !== 'function') return;

      if (typeof this.ctx.storage.getAlarm === 'function') {
        try {
          const existing = await this.ctx.storage.getAlarm();
          if (existing !== null && existing !== undefined) return;
        } catch (e) {}
      }

      const next = Date.now() + C.NUMBER_INTERVAL_MS;
      await this.ctx.storage.setAlarm(next);
    } catch (e) {}
  }

  async alarm() {
    try {
      if (this.isDestroyed || this.closing) return;

      this._isNumberUpdating = false;
      this._numberUpdateStart = null;

      if (!this._restored && this._restorePromise) {
        try {
          await _withTimeout(this._restorePromise, C.CACHE_LOAD_TIMEOUT, 'alarmRestore');
        } catch (e) {}
      }

      try {
        const now = Date.now();
        for (const [u, ts] of this._joinCooldown) {
          if (now - ts > C.JOIN_COOLDOWN_TTL_MS) {
            this._joinCooldown.delete(u);
          }
        }
      } catch (e) {}

      await this._updateNumber();

      try {
        if (this._restoreDone && !this._isRestoring) {
          const liveWsList = [];
          for (const ws of (this.wsSet || new Set())) {
            try {
              if (ws && ws.readyState === 1) liveWsList.push(ws);
            } catch (e) {}
          }
          await this._verifyAndCleanupOrphanSeats(liveWsList);
        }
      } catch (e) {}

    } catch (e) {
      this._handleError('alarm', e);
    } finally {
      if (!this.isDestroyed && !this.closing) {
        try {
          if (this.ctx && this.ctx.storage && typeof this.ctx.storage.setAlarm === 'function') {
            const next = Date.now() + C.NUMBER_INTERVAL_MS;
            await this.ctx.storage.setAlarm(next);
          }
        } catch (e) {
          try {
            if (!this.isDestroyed && !this.closing && this.ctx?.storage?.setAlarm) {
              await this.ctx.storage.setAlarm(Date.now() + 60000);
            }
          } catch (e2) {}
        }
      }
    }
  }

  async _updateNumber() {
    try {
      if (this.isDestroyed || this.closing) return;

      if (this._isNumberUpdating) {
        if (this._numberUpdateStart && Date.now() - this._numberUpdateStart > 30000) {
          this._isNumberUpdating = false;
          this._numberUpdateStart = null;
        } else {
          return;
        }
      }

      this._isNumberUpdating = true;
      this._numberUpdateStart = Date.now();

      try {
        const max = C.MAX_NUMBER;
        let next = (Number(this.currentNumber) || 1) + 1;
        if (next > max || next < 1) next = 1;
        this.currentNumber = next;

        if (this._storageCache) {
          this._storageCache.currentNumber = this.currentNumber;
        }

        await this._saveCurrentNumber();

        if (!this._isRestoring && !this.isDestroyed && !this.closing) {
          let i = 0;
          for (const [room, clients] of (this.roomClients || new Map())) {
            if (this.isDestroyed || this.closing) break;
            if (clients?.size > 0) {
              this.broadcast(room, ["currentNumber", this.currentNumber]);
            }
            if (++i % C.BROADCAST_BATCH_YIELD === 0) {
              await new Promise(resolve => setTimeout(resolve, 0));
            }
          }
        }

      } catch (e) {
        this._handleError('_updateNumber', e);
      } finally {
        this._isNumberUpdating = false;
        this._numberUpdateStart = null;
      }
    } catch (e) {}
  }

  async _ensureHistoryTable(room) {
    try {
      if (!this.db) return false;
      const tableName = K_HISTORY_TABLE(room);

      if (this._historyTableReady.has(tableName)) return true;
      if (this._historyTableFailed.has(tableName)) return false;

      await _withTimeout(
        this.db.prepare(`
          CREATE TABLE IF NOT EXISTS ${tableName} (
            timestamp INTEGER PRIMARY KEY,
            chat_data TEXT NOT NULL,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
          )
        `).run(),
        C.D1_QUERY_TIMEOUT_MS,
        'createHistoryTable'
      );

      this._historyTableReady.add(tableName);
      this._historyTableFailed.delete(tableName);
      return true;
    } catch (e) {
      this._historyTableFailed.add(K_HISTORY_TABLE(room));
      return false;
    }
  }

  // FIX [L3]: hindari loop SELECT berulang per milidetik ke D1
  async _saveHistoryChat(room, chatDataArray) {
    try {
      if (!this.db) return false;
      if (!room || !Array.isArray(chatDataArray)) return false;

      const tableOk = await this._ensureHistoryTable(room);
      if (!tableOk) return false;

      const noimg = chatDataArray[2] ?? 10000;
      const username = chatDataArray[3] ?? "";
      const message = chatDataArray[4] ?? "";
      const color = chatDataArray[5];
      const textColor = chatDataArray[6];

      const javaFormat = [
        Number(noimg) || 10000,
        _parseColorVal(color, 1),
        String(username),
        String(message),
        _parseColorVal(textColor, 1),
        0
      ];

      const tableName = K_HISTORY_TABLE(room);
      const serialized = JSON.stringify(javaFormat);
      const maxTries = Math.min(5, C.HISTORY_COLLISION_MAX || 5);
      const baseTs = Date.now();

      for (let i = 0; i < maxTries; i++) {
        const ts = baseTs + i;
        const res = await _withTimeout(
          this.db.prepare(`
            INSERT OR IGNORE INTO ${tableName}
            (timestamp, chat_data)
            VALUES (?, ?)
          `).bind(ts, serialized).run(),
          C.HISTORY_TIMEOUT_MS,
          'saveHistory'
        );
        const changes = res?.meta?.changes ?? 1;
        if (changes > 0) {
          return ts;
        }
      }

      const fallbackTs = baseTs + maxTries + Math.floor(Math.random() * 50);
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${tableName}
          (timestamp, chat_data)
          VALUES (?, ?)
        `).bind(fallbackTs, serialized).run(),
        C.HISTORY_TIMEOUT_MS,
        'saveHistoryFallback'
      );

      return fallbackTs;
    } catch (e) {
      return false;
    }
  }

  async _loadHistoryChat(room) {
    try {
      if (!this.db) return [];
      const tableOk = await this._ensureHistoryTable(room);
      if (!tableOk) return [];

      const tableName = K_HISTORY_TABLE(room);

      const query = `
        SELECT timestamp, chat_data
        FROM ${tableName}
        ORDER BY timestamp DESC
        LIMIT ${C.HISTORY_LIMIT}
      `;

      const result = await _withTimeout(
        this.db.prepare(query).all(),
        C.HISTORY_TIMEOUT_MS,
        'loadHistory'
      );
      const rows = result?.results || [];

      return rows.reverse().map(r => {
        let arr = null;
        try { arr = JSON.parse(r.chat_data); } catch (e) {}

        return {
          timestamp: r.timestamp,
          java: Array.isArray(arr) ? arr : [10000, 1, "", "", 1, 0]
        };
      });
    } catch (e) {
      return [];
    }
  }

  async _checkAndResetHistory(room) {
    try {
      if (!this.db) return false;
      const tableOk = await this._ensureHistoryTable(room);
      if (!tableOk) return false;

      const tableName = K_HISTORY_TABLE(room);

      const row = await _withTimeout(
        this.db.prepare(`
          SELECT MIN(timestamp) AS first_ts FROM ${tableName}
        `).first(),
        C.D1_QUERY_TIMEOUT_MS,
        'checkHistoryAge'
      );

      if (!row || !row.first_ts) return false;

      const nowTs = Date.now();
      const age = nowTs - row.first_ts;

      if (age > C.HISTORY_MAX_AGE_MS) {
        await _withTimeout(
          this.db.prepare(`DROP TABLE IF EXISTS ${tableName}`).run(),
          C.D1_QUERY_TIMEOUT_MS,
          'dropHistoryTable'
        );
        this._historyTableReady.delete(tableName);
        this._historyTableFailed.delete(tableName);
        return true;
      }

      return false;
    } catch (e) {
      return false;
    }
  }

  _randMultyDelay() {
    return Math.floor(Math.random() * (C.MULTY_MAX_MS - C.MULTY_MIN_MS + 1)) + C.MULTY_MIN_MS;
  }

  _parseMultyRow(chatRaw, numberRaw, indexRaw) {
    let chatList = [];

    if (chatRaw) {
      try {
        let arr = JSON.parse(chatRaw);

        if (Array.isArray(arr) && arr.length > 0 && Array.isArray(arr[0])) {
          const flat = [];
          for (const sub of arr) {
            if (Array.isArray(sub)) {
              for (const item of sub) {
                if (item && typeof item === 'object') flat.push(item);
              }
            } else if (sub && typeof sub === 'object') {
              flat.push(sub);
            }
          }
          arr = flat;
        }

        if (Array.isArray(arr)) {
          for (const item of arr) {
            if (!item || typeof item !== 'object') continue;
            if (!item.sender || !item.text) continue;

            const color = (item.color !== undefined && item.color !== null && item.color !== "")
              ? String(item.color) : DEFAULT_MULTY_COLOR;
            const textColor = (item.textColor !== undefined && item.textColor !== null && item.textColor !== "")
              ? String(item.textColor) : DEFAULT_MULTY_TEXT_COLOR;

            chatList.push({
              noimg: item.noimg ?? 10000,
              sender: String(item.sender),
              text: String(item.text),
              color,
              textColor
            });
          }
        }
      } catch (e) {}
    }

    let numberNext = 1;
    if (numberRaw) {
      const n = parseInt(numberRaw, 10);
      if (!isNaN(n) && n >= 1) numberNext = n;
    }

    let index = 0;
    if (indexRaw) {
      const i = parseInt(indexRaw, 10);
      if (!isNaN(i) && i >= 0) index = i;
    }

    return { chatList, numberNext, index };
  }

  async _loadAllMultyFromTable() {
    try {
      if (!this.db) return new Map();

      const result = await _withTimeout(
        this.db.prepare(`SELECT key, value FROM ${TABLE_MULTY}`).all(),
        C.D1_QUERY_TIMEOUT_MS,
        'loadAllMulty'
      );

      const rows = result?.results || [];

      const bucket = new Map();
      for (const room of ROOMS) {
        bucket.set(room, {
          chatRaw: null,
          numberRaw: null,
          indexRaw: null,
          runningRaw: null
        });
      }

      let legacyChatRaw = null;
      let legacyNumberRaw = null;
      let noimgCacheRaw = null;
      let colorCacheRaw = null;

      for (const row of rows) {
        const key = row?.key;
        const value = row?.value;
        if (!key || value === undefined || value === null) continue;

        if (key === 'chat_multy') { legacyChatRaw = value; continue; }
        if (key === 'number') { legacyNumberRaw = value; continue; }
        if (key === K_MULTY_NOIMG_CACHE) { noimgCacheRaw = value; continue; }
        if (key === K_MULTY_COLOR_CACHE) { colorCacheRaw = value; continue; }

        if (key.startsWith('chat_multy_')) {
          const room = key.slice('chat_multy_'.length);
          if (bucket.has(room)) bucket.get(room).chatRaw = value;
          continue;
        }

        if (key.startsWith('number_')) {
          const room = key.slice('number_'.length);
          if (bucket.has(room)) bucket.get(room).numberRaw = value;
          continue;
        }

        if (key.startsWith('index_')) {
          const room = key.slice('index_'.length);
          if (bucket.has(room)) bucket.get(room).indexRaw = value;
          continue;
        }

        if (key.startsWith('multy_running_')) {
          const room = key.slice('multy_running_'.length);
          if (bucket.has(room)) bucket.get(room).runningRaw = value;
          continue;
        }
      }

      const defBucket = bucket.get(DEFAULT_MULTY_ROOM);
      if (defBucket) {
        if (!defBucket.chatRaw && legacyChatRaw) {
          defBucket.chatRaw = legacyChatRaw;
          this.db.prepare(`
            INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
          `).bind(K_CHAT(DEFAULT_MULTY_ROOM), legacyChatRaw).run().catch(() => {});
        }
        if (!defBucket.numberRaw && legacyNumberRaw) {
          defBucket.numberRaw = legacyNumberRaw;
          this.db.prepare(`
            INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
          `).bind(K_NUMBER(DEFAULT_MULTY_ROOM), legacyNumberRaw).run().catch(() => {});
        }
      }

      if (noimgCacheRaw) {
        try {
          const obj = JSON.parse(noimgCacheRaw);
          if (obj && typeof obj === 'object') {
            this._userNoimgCache = new Map();
            for (const [username, noimg] of Object.entries(obj)) {
              const n = parseInt(noimg, 10);
              if (!isNaN(n) && n > 0) {
                this._userNoimgCache.set(username, n);
              }
            }
          }
        } catch (e) {}
      }

      if (colorCacheRaw) {
        try {
          const obj = JSON.parse(colorCacheRaw);
          if (obj && typeof obj === 'object') {
            this._userColorCache = new Map();
            for (const [username, c] of Object.entries(obj)) {
              if (!c || typeof c !== 'object') continue;
              const color = (c.color !== undefined && c.color !== null && c.color !== "")
                ? String(c.color) : null;
              const textColor = (c.textColor !== undefined && c.textColor !== null && c.textColor !== "")
                ? String(c.textColor) : null;
              if (color !== null || textColor !== null) {
                this._userColorCache.set(username, { color, textColor });
              }
            }
          }
        } catch (e) {}
      }

      const out = new Map();
      for (const [room, raw] of bucket) {
        const parsed = this._parseMultyRow(raw.chatRaw, raw.numberRaw, raw.indexRaw);
        parsed.running = raw.runningRaw === "1";

        const hasAny = parsed.chatList.length > 0
          || parsed.running
          || raw.numberRaw !== null
          || raw.indexRaw !== null;

        if (hasAny) out.set(room, parsed);
      }

      return out;
    } catch (e) {
      return new Map();
    }
  }

  async _loadMultyFromTable(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return { chatList: [], numberNext: 1, index: 0, running: false };

      let rowChat = null;
      let rowNum = null;
      let rowIdx = null;
      let rowRunning = null;

      try {
        rowChat = await _withTimeout(
          this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
            .bind(K_CHAT(r)).first(),
          C.D1_QUERY_TIMEOUT_MS, 'loadMultyChat'
        );
      } catch (e) {}

      try {
        rowNum = await _withTimeout(
          this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
            .bind(K_NUMBER(r)).first(),
          C.D1_QUERY_TIMEOUT_MS, 'loadMultyNumber'
        );
      } catch (e) {}

      try {
        rowIdx = await _withTimeout(
          this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
            .bind(K_INDEX(r)).first(),
          C.D1_QUERY_TIMEOUT_MS, 'loadMultyIndex'
        );
      } catch (e) {}

      try {
        rowRunning = await _withTimeout(
          this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
            .bind(K_RUNNING(r)).first(),
          C.D1_QUERY_TIMEOUT_MS, 'loadMultyRunning'
        );
      } catch (e) {}

      if ((!rowChat || !rowChat.value) && r === DEFAULT_MULTY_ROOM) {
        try {
          const oldChat = await _withTimeout(
            this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = 'chat_multy'`).first(),
            C.D1_QUERY_TIMEOUT_MS, 'loadLegacyChat'
          );
          if (oldChat?.value) {
            rowChat = oldChat;
            this.db.prepare(`
              INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
              VALUES (?, ?, CURRENT_TIMESTAMP)
            `).bind(K_CHAT(r), oldChat.value).run().catch(() => {});
          }
        } catch (e) {}
      }

      if ((!rowNum || !rowNum.value) && r === DEFAULT_MULTY_ROOM) {
        try {
          const oldNum = await _withTimeout(
            this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = 'number'`).first(),
            C.D1_QUERY_TIMEOUT_MS, 'loadLegacyNumber'
          );
          if (oldNum?.value) {
            rowNum = oldNum;
            this.db.prepare(`
              INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
              VALUES (?, ?, CURRENT_TIMESTAMP)
            `).bind(K_NUMBER(r), oldNum.value).run().catch(() => {});
          }
        } catch (e) {}
      }

      const parsed = this._parseMultyRow(
        rowChat?.value ?? null,
        rowNum?.value ?? null,
        rowIdx?.value ?? null
      );
      parsed.running = rowRunning?.value === "1";
      return parsed;
    } catch (e) {
      return { chatList: [], numberNext: 1, index: 0, running: false };
    }
  }

  async _saveMultyChatToTable(room, chatList) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_CHAT(r), JSON.stringify(chatList)).run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveMultyChat'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  async _saveMultyNumberToTable(room, numberNext) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_NUMBER(r), String(numberNext)).run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveMultyNumber'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  async _saveMultyIndexToTable(room, indexNext) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_INDEX(r), String(indexNext)).run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveMultyIndex'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  async _saveMultyRunningToTable(room, running) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      await _withTimeout(
        this.db.prepare(`
          INSERT OR REPLACE INTO ${TABLE_MULTY} (key, value, updated_at)
          VALUES (?, ?, CURRENT_TIMESTAMP)
        `).bind(K_RUNNING(r), running ? "1" : "0").run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveMultyRunning'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  async _loadMultyRunningFromTable(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      const row = await _withTimeout(
        this.db.prepare(`SELECT value FROM ${TABLE_MULTY} WHERE key = ?`)
          .bind(K_RUNNING(r)).first(),
        C.D1_QUERY_TIMEOUT_MS, 'loadMultyRunning'
      );
      return row?.value === "1";
    } catch (e) {
      return false;
    }
  }

  async _deleteMultyChatFromTable(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    try {
      if (!this.db) return false;
      await _withTimeout(
        this.db.prepare(`DELETE FROM ${TABLE_MULTY} WHERE key = ?`).bind(K_CHAT(r)).run(),
        C.D1_DELETE_TIMEOUT_MS, 'deleteMultyChat'
      );
      return true;
    } catch (e) {
      return false;
    }
  }

  _startMultyLoop(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    const st = this._getMultyState(r);
    try {
      if (st.loopTimer) {
        this._cleartrackedTimeout(st.loopTimer);
        st.loopTimer = null;
      }

      if (!st.running || this.closing || this.isDestroyed) return;

      const clients = this.roomClients?.get(r);
      if (!clients || clients.size === 0) {
        st.loopTimer = null;
        return;
      }

      const delay = this._randMultyDelay();

      const timerId = this._trackTimeout(async () => {
        if (st.loopTimer === timerId) {
          st.loopTimer = null;
        }

        if (!st.running || this.closing || this.isDestroyed) return;

        if (st.tickRunning) return;
        st.tickRunning = true;

        try {
          const clientsNow = this.roomClients?.get(r);
          if (!clientsNow || clientsNow.size === 0) {
            return;
          }

          try {
            await this._nextMultyChat(r);
          } catch (e) {}
        } finally {
          st.tickRunning = false;
        }

        if (st.running && !this.closing && !this.isDestroyed) {
          this._startMultyLoop(r);
        }
      }, delay);

      st.loopTimer = timerId;
    } catch (e) {}
  }

  _stopMultyLoop(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    const st = this._getMultyState(r);
    try {
      if (st.loopTimer) {
        this._cleartrackedTimeout(st.loopTimer);
        st.loopTimer = null;
      }
      st.tickRunning = false;
    } catch (e) {}
  }

  _stopAllMultyLoops() {
    for (const room of this._multyState.keys()) {
      this._stopMultyLoop(room);
    }
  }

  async _nextMultyChat(room) {
    const r = room || DEFAULT_MULTY_ROOM;
    const st = this._getMultyState(r);
    try {
      if (!st.running) return false;
      if (this.isDestroyed || this.closing) return false;

      const clients = this.roomClients?.get(r);
      if (!clients || clients.size === 0) {
        return false;
      }

      if (!Array.isArray(st.chatList) || st.chatList.length === 0 || st.index >= st.chatList.length) {
        st.running = false;
        st.index = 0;
        st.chatList = [];
        st.numberNext = 1;
        this._stopMultyLoop(r);

        this._deleteMultyChatFromTable(r).catch(() => {});
        this._saveMultyRunningToTable(r, false).catch(() => {});
        this._saveMultyIndexToTable(r, 0).catch(() => {});
        this._saveMultyNumberToTable(r, 1).catch(() => {});

        this.broadcast(r, ["multyStop", r]);
        return false;
      }

      const chat = st.chatList[st.index];
      if (!chat || typeof chat !== 'object') {
        st.index++;
        this._saveMultyIndexToTable(r, st.index).catch(() => {});
        return st.running;
      }

      const username = chat.sender || "";
      const chatMsg = chat.text || "";

      let chatColor = DEFAULT_MULTY_COLOR;
      let chatTextColor = DEFAULT_MULTY_TEXT_COLOR;

      try {
        const colorCache = this._userColorCache?.get(username);
        if (colorCache) {
          if (colorCache.color !== null && colorCache.color !== undefined) {
            chatColor = colorCache.color;
          }
          if (colorCache.textColor !== null && colorCache.textColor !== undefined) {
            chatTextColor = colorCache.textColor;
          }
        } else {
          if (chat.color !== undefined && chat.color !== null && chat.color !== "") {
            chatColor = String(chat.color);
          }
          if (chat.textColor !== undefined && chat.textColor !== null && chat.textColor !== "") {
            chatTextColor = String(chat.textColor);
          }
        }
      } catch (e) {}

      let chatNoimg = 10000;
      try {
        const cached = this._userNoimgCache?.get(username);
        if (cached && cached > 0) {
          chatNoimg = cached;
        }
      } catch (e) {}

      if (chatMsg) {
        const chatData = ["chat", r, chatNoimg, username, chatMsg, chatColor, chatTextColor];

        this.broadcast(r, chatData);
        this.broadcast(r, ["multyNumber", st.numberNext, r]);

        try {
          await _withTimeout(
            this._saveHistoryChat(r, chatData),
            C.MULTY_HISTORY_TIMEOUT_MS,
            'saveHistoryMulty'
          );
        } catch (e) {}
      }

      st.numberNext++;
      if (st.numberNext > C.MAX_MULTY_NUMBER) st.numberNext = 1;

      this._saveMultyNumberToTable(r, st.numberNext).catch(() => {});

      st.index++;

      this._saveMultyIndexToTable(r, st.index).catch(() => {});

      if (st.index >= st.chatList.length) {
        st.running = false;
        st.index = 0;
        st.chatList = [];
        st.numberNext = 1;
        this._stopMultyLoop(r);

        this._deleteMultyChatFromTable(r).catch(() => {});
        this._saveMultyRunningToTable(r, false).catch(() => {});
        this._saveMultyIndexToTable(r, 0).catch(() => {});
        this._saveMultyNumberToTable(r, 1).catch(() => {});

        this.broadcast(r, ["multyStop", r]);
        return false;
      }

      return true;
    } catch (e) {
      return false;
    }
  }

  async _restoreWithRetry() {
    let attempts = 0;

    try {
      while (attempts < C.MAX_RESTORE_ATTEMPTS) {
        if (this.isDestroyed || this.closing) break;
        try {
          attempts++;
          this._isRestoring = true;
          const result = await this._restoreAllState();
          this._restoreAttempts = attempts;
          return result;
        } catch (e) {
          this._restoreAttempts = attempts;

          if (attempts < C.MAX_RESTORE_ATTEMPTS && !this.isDestroyed && !this.closing) {
            await new Promise(resolve => setTimeout(resolve, C.RESTORE_RETRY_DELAY_MS));
          }
        }
      }

      this._restored = true;
      this._restoreDone = true;
      this._restoreFailed = true;
      if (!this._cacheInitialized) {
        this._storageCache = this._storageCache || { roomsData: {}, currentNumber: 1 };
        this._cacheInitialized = true;
      }

      return this._storageCache || { roomsData: {}, currentNumber: 1 };
    } finally {
      this._isRestoring = false;
    }
  }

  async _loadFromStorage() {
    try {
      if (!this.db) {
        this._storageCache = { roomsData: {}, currentNumber: 1 };
        this._cacheInitialized = true;
        this.currentNumber = 1;
        this._userIndex = new Map();
        return this._storageCache;
      }

      try {
        await _withTimeout(
          this.db.prepare(`
            CREATE TABLE IF NOT EXISTS ${TABLE_NAME} (
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL,
              updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
          `).run(),
          C.D1_QUERY_TIMEOUT_MS,
          'createTable'
        );
      } catch (e) {}

      try {
        await _withTimeout(
          this.db.prepare(`
            CREATE TABLE IF NOT EXISTS ${TABLE_MULTY} (
              key TEXT PRIMARY KEY,
              value TEXT NOT NULL,
              updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
          `).run(),
          C.D1_QUERY_TIMEOUT_MS,
          'createMultyTable'
        );
      } catch (e) {}

      let result;
      try {
        result = await _withTimeout(
          this.db.prepare(`SELECT key, value FROM ${TABLE_NAME}`).all(),
          C.D1_QUERY_TIMEOUT_MS,
          'selectAll'
        );
      } catch (e) {
        try {
          await _withTimeout(
            this.db.prepare(`
              CREATE TABLE IF NOT EXISTS ${TABLE_NAME} (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
              )
            `).run(),
            C.D1_QUERY_TIMEOUT_MS,
            'recreateTable'
          );
          result = await _withTimeout(
            this.db.prepare(`SELECT key, value FROM ${TABLE_NAME}`).all(),
            C.D1_QUERY_TIMEOUT_MS,
            'reselectAll'
          );
        } catch (e2) {
          result = { results: [] };
        }
      }

      const roomsData = {};
      for (const room of ROOMS) {
        roomsData[room] = { seat: {}, point: {}, mute: false };
      }

      let currentNumber = 1;
      const results = result?.results || [];

      const userSeatMap = new Map();

      for (const row of results) {
        try {
          const key = row?.key;
          if (!key || typeof key !== 'string') continue;

          let value;
          try {
            value = JSON.parse(row.value);
          } catch (e) {
            continue;
          }

          if (key === 'current_number') {
            const n = parseInt(value, 10);
            if (!isNaN(n)) currentNumber = n;
            continue;
          }

          const firstU = key.indexOf('_');
          if (firstU < 0) continue;
          const secondU = key.indexOf('_', firstU + 1);
          if (secondU < 0) continue;

          const type = key.slice(0, firstU);
          const roomName = key.slice(firstU + 1, secondU);
          const rest = key.slice(secondU + 1);

          if (!ROOMS_SET.has(roomName)) continue;

          if (type === 'mute') {
            roomsData[roomName].mute = value === true || value === 'true';
            continue;
          }

          const seatNumber = parseInt(rest, 10);
          if (isNaN(seatNumber) || seatNumber < 1 || seatNumber > C.MAX_SEATS) continue;

          if (type === 'seat') {
            if (value && typeof value === 'object' && value.namauser) {
              const uname = value.namauser;
              const isMulti = value.isMulti === true;

              roomsData[roomName].seat[seatNumber] = value;

              const prev = userSeatMap.get(uname);
              if (!prev || (isMulti && !prev.isMulti)) {
                userSeatMap.set(uname, {
                  key, seat: seatNumber, room: roomName, isMulti
                });
              }
            }
          } else if (type === 'point') {
            if (value && typeof value === 'object') {
              roomsData[roomName].point[seatNumber] = value;
            }
          }
        } catch (e) {
          continue;
        }
      }

      this._storageCache = { roomsData, currentNumber };
      this._cacheInitialized = true;
      this.currentNumber = currentNumber;
      this._cacheLoadAttempts = 0;

      this._rebuildUserIndex();

      return this._storageCache;

    } catch (e) {
      this._cacheLoadAttempts = (this._cacheLoadAttempts || 0) + 1;
      if (!this._storageCache) {
        const roomsData = {};
        for (const room of ROOMS) {
          roomsData[room] = { seat: {}, point: {}, mute: false };
        }
        this._storageCache = { roomsData, currentNumber: this.currentNumber || 1 };
      }
      this._cacheInitialized = true;
      return this._storageCache;
    }
  }

  async _saveSeat(roomName, seatNumber, seatData) {
    if (!this.db) return;
    try {
      const key = `seat_${roomName}_${seatNumber}`;
      if (!seatData || !seatData.namauser || String(seatData.namauser).trim() === '') {
        await _withTimeout(
          this.db.prepare(`DELETE FROM ${TABLE_NAME} WHERE key = ?`).bind(key).run(),
          C.D1_DELETE_TIMEOUT_MS, 'deleteSeat'
        );
        return;
      }
      await _withTimeout(
        this.db
          .prepare(`INSERT OR REPLACE INTO ${TABLE_NAME} (key, value) VALUES (?, ?)`)
          .bind(key, JSON.stringify(seatData))
          .run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveSeat'
      );
    } catch (e) {}
  }

  // Simpan posisi di belakang jalur realtime. Perubahan berulang untuk
  // room/seat yang sama digabung, dan penulisan untuk key yang sama diserialkan.
  _schedulePointSave(roomName, seatNumber, pointData) {
    try {
      if (!this.db || this.closing || this.isDestroyed) return;
      if (!this._pointSaveTimers) this._pointSaveTimers = new Map();
      if (!this._pendingPointSaves) this._pendingPointSaves = new Map();
      if (!this._pointSaveChains) this._pointSaveChains = new Map();

      const key = `point_${roomName}_${seatNumber}`;
      this._pendingPointSaves.set(key, { roomName, seatNumber, pointData });

      const oldTimer = this._pointSaveTimers.get(key);
      if (oldTimer) this._cleartrackedTimeout(oldTimer);

      const timer = this._trackTimeout(async () => {
        this._pointSaveTimers.delete(key);
        const pending = this._pendingPointSaves.get(key);
        if (!pending || this.closing || this.isDestroyed) return;
        this._pendingPointSaves.delete(key);

        const previous = this._pointSaveChains.get(key) || Promise.resolve();
        const next = previous.catch(() => {}).then(() => {
          if (this.closing || this.isDestroyed) return;
          return this._savePoint(
            pending.roomName, pending.seatNumber, pending.pointData
          );
        });
        this._pointSaveChains.set(key, next);
        try { await next; } catch (e) {}
        if (this._pointSaveChains.get(key) === next) {
          this._pointSaveChains.delete(key);
        }

        // Jika update baru datang ketika penulisan sebelumnya berjalan,
        // pastikan nilai terbaru tetap dijadwalkan untuk disimpan.
        if (this._pendingPointSaves.has(key) && !this._pointSaveTimers.has(key)
          && !this.closing && !this.isDestroyed) {
          this._schedulePointSave(
            roomName, seatNumber, this._pendingPointSaves.get(key).pointData
          );
        }
      }, C.POINT_SAVE_DEBOUNCE_MS);

      if (timer !== null) this._pointSaveTimers.set(key, timer);
    } catch (e) {
      this._handleError?.('_schedulePointSave', e);
    }
  }

  async _savePoint(roomName, seatNumber, pointData) {
    if (!this.db) return;
    try {
      const key = `point_${roomName}_${seatNumber}`;
      if (!pointData || (pointData.x === 0 && pointData.y === 0 && !pointData.fast)) {
        await _withTimeout(
          this.db.prepare(`DELETE FROM ${TABLE_NAME} WHERE key = ?`).bind(key).run(),
          C.D1_DELETE_TIMEOUT_MS, 'deletePoint'
        );
        return;
      }
      await _withTimeout(
        this.db
          .prepare(`INSERT OR REPLACE INTO ${TABLE_NAME} (key, value) VALUES (?, ?)`)
          .bind(key, JSON.stringify(pointData))
          .run(),
        C.D1_WRITE_TIMEOUT_MS, 'savePoint'
      );
    } catch (e) {}
  }

  async _saveMute(roomName, muted) {
    if (!this.db) return;
    try {
      const key = `mute_${roomName}`;
      if (muted === false) {
        await _withTimeout(
          this.db.prepare(`DELETE FROM ${TABLE_NAME} WHERE key = ?`).bind(key).run(),
          C.D1_DELETE_TIMEOUT_MS, 'deleteMute'
        );
        return;
      }
      await _withTimeout(
        this.db
          .prepare(`INSERT OR REPLACE INTO ${TABLE_NAME} (key, value) VALUES (?, ?)`)
          .bind(key, JSON.stringify(muted))
          .run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveMute'
      );
    } catch (e) {}
  }

  async _saveCurrentNumber() {
    if (!this.db) return;
    try {
      const n = (typeof this.currentNumber === 'number' && this.currentNumber >= 1)
        ? this.currentNumber
        : 1;
      await _withTimeout(
        this.db
          .prepare(`INSERT OR REPLACE INTO ${TABLE_NAME} (key, value) VALUES (?, ?)`)
          .bind('current_number', String(n))
          .run(),
        C.D1_WRITE_TIMEOUT_MS, 'saveCurrentNumber'
      );
    } catch (e) {}
  }

  async _forceDeleteFromD1(username) {
    if (!this.db) return true;
    if (!username) return true;

    const u = String(username);

    try {
      await _withTimeout(
        this.db.prepare(`
          DELETE FROM ${TABLE_NAME}
          WHERE key LIKE 'seat_%'
          AND json_valid(value)
          AND json_extract(value, '$.namauser') = ?
          AND (json_extract(value, '$.isMulti') IS NULL OR json_extract(value, '$.isMulti') != 1)
        `).bind(u).run(),
        C.D1_DELETE_TIMEOUT_MS, 'forceDeleteJson'
      );
    } catch (e) {
      try {
        await _withTimeout(
          this.db.prepare(`
            DELETE FROM ${TABLE_NAME}
            WHERE key LIKE 'seat_%'
            AND value LIKE ?
            AND value NOT LIKE '%"isMulti":true%'
          `).bind(`%"namauser":"${u}"%`).run(),
          C.D1_DELETE_TIMEOUT_MS, 'forceDeleteLike'
        );
      } catch (e2) {}
    }

    return true;
  }

  async _wipeUserEverywhere(username) {
    if (!username) return 0;

    await this._ensureCacheInitialized();
    const roomsData = this._storageCache?.roomsData || {};
    const removedSeats = [];
    const affectedRooms = new Set();

    for (const [roomName, roomBucket] of Object.entries(roomsData)) {
      if (!roomBucket?.seat) continue;

      for (const [seatStr, data] of Object.entries(roomBucket.seat)) {
        if (data?.namauser !== username) continue;

        const seatNum = parseInt(seatStr, 10);
        if (isNaN(seatNum)) continue;

        removedSeats.push({ roomName, seatNum, seatStr });
      }
    }

    if (this.db) {
      try {
        await _withTimeout(
          this.db.prepare(`
            DELETE FROM ${TABLE_NAME}
            WHERE key LIKE 'seat_%'
            AND json_valid(value)
            AND json_extract(value, '$.namauser') = ?
          `).bind(username).run(),
          C.D1_DELETE_TIMEOUT_MS, 'wipeUserJson'
        );
      } catch (e) {
        try {
          await _withTimeout(
            this.db.prepare(`
              DELETE FROM ${TABLE_NAME}
              WHERE key LIKE 'seat_%'
              AND value LIKE ?
            `).bind(`%"namauser":"${username}"%`).run(),
            C.D1_DELETE_TIMEOUT_MS, 'wipeUserLike'
          );
        } catch (e2) {}
      }

      for (const item of removedSeats) {
        try {
          await _withTimeout(
            this.db
              .prepare(`DELETE FROM ${TABLE_NAME} WHERE key = ?`)
              .bind(`point_${item.roomName}_${item.seatNum}`)
              .run(),
            C.D1_DELETE_TIMEOUT_MS, 'wipePoint'
          );
        } catch (e) {}
      }
    }

    for (const item of removedSeats) {
      const { roomName, seatNum, seatStr } = item;
      const roomBucket = this._storageCache?.roomsData?.[roomName];
      if (!roomBucket) continue;

      if (roomBucket.seat) delete roomBucket.seat[seatStr];
      if (roomBucket.point) delete roomBucket.point[seatStr];

      if (!this._isRestoring) {
        this.broadcast(roomName, ["removeKursi", roomName, seatNum]);
      }
      affectedRooms.add(roomName);
    }

    this._removeUserIndex(username);
    this._userNoimgCache.delete(username);
    this._userColorCache.delete(username);
    this._scheduleSaveNoimgCache();
    this._scheduleSaveColorCache();

    try {
      for (const [w, data] of (this.wsActiveMulti || new Map())) {
        if (data?.username === username) {
          this.wsActiveMulti.delete(w);
        }
      }
    } catch (e) {}

    for (const roomName of affectedRooms) {
      try { await this.updateRoomCount(roomName); } catch (e) {}
    }

    return removedSeats.length;
  }

  async _lightDeleteAllSeatsForUser(username, options = {}) {
    if (!username) return 0;

    const keepRoom = options.keepRoom || null;
    const keepSeat = options.keepSeat || null;
    const forceMulti = options.forceMulti === true;

    const seatsToDelete = [];

    try {
      const roomsData = this._storageCache?.roomsData || {};
      for (const [roomName, roomBucket] of Object.entries(roomsData)) {
        if (!roomBucket?.seat) continue;
        for (const [seatStr, data] of Object.entries(roomBucket.seat)) {
          if (data?.namauser !== username) continue;

          const seatNum = parseInt(seatStr, 10);
          if (isNaN(seatNum)) continue;

          if (keepRoom && keepSeat && roomName === keepRoom && seatNum === keepSeat) {
            continue;
          }

          if (!forceMulti && data.isMulti === true) {
            continue;
          }

          seatsToDelete.push({ roomName, seatNum, seatStr });
        }
      }

      if (seatsToDelete.length === 0) return 0;

      if (this.db) {
        if (!keepRoom && !keepSeat) {
          try {
            await _withTimeout(
              this.db.prepare(`
                DELETE FROM ${TABLE_NAME}
                WHERE key LIKE 'seat_%'
                AND json_valid(value)
                AND json_extract(value, '$.namauser') = ?
                AND (json_extract(value, '$.isMulti') IS NULL OR json_extract(value, '$.isMulti') != 1)
              `).bind(username).run(),
              C.D1_DELETE_TIMEOUT_MS, 'lightDeleteJson'
            );
          } catch (e) {
            try {
              await _withTimeout(
                this.db.prepare(`
                  DELETE FROM ${TABLE_NAME}
                  WHERE key LIKE 'seat_%'
                  AND value LIKE ?
                  AND value NOT LIKE '%"isMulti":true%'
                `).bind(`%"namauser":"${username}"%`).run(),
                C.D1_DELETE_TIMEOUT_MS, 'lightDeleteLike'
              );
            } catch (e2) {}
          }
        } else {
          for (const item of seatsToDelete) {
            try {
              await _withTimeout(
                this.db
                  .prepare(`DELETE FROM ${TABLE_NAME} WHERE key IN (?, ?)`)
                  .bind(`seat_${item.roomName}_${item.seatNum}`, `point_${item.roomName}_${item.seatNum}`)
                  .run(),
                C.D1_DELETE_TIMEOUT_MS, 'lightDeleteSeatPoint'
              );
            } catch (e) {}
          }
        }
      }

      let removedCount = 0;
      for (const item of seatsToDelete) {
        const { roomName, seatNum, seatStr } = item;
        const roomBucket = this._storageCache?.roomsData?.[roomName];
        if (!roomBucket?.seat) continue;

        delete roomBucket.seat[seatStr];
        if (roomBucket.point) delete roomBucket.point[seatStr];

        if (!this._isRestoring) {
          this.broadcast(roomName, ["removeKursi", roomName, seatNum]);
        }

        removedCount++;
      }

      const affectedRooms = new Set(seatsToDelete.map(s => s.roomName));
      for (const roomName of affectedRooms) {
        try {
          await this.updateRoomCount(roomName);
        } catch (e) {}
      }

      if (removedCount > 0) {
        this._removeUserIndex(username);
      }

      return removedCount;
    } catch (e) {
      return 0;
    }
  }

  async _getRoomBucket(roomName) {
    try {
      await this._ensureCacheInitialized();
      if (!this._storageCache?.roomsData) {
        this._storageCache = { roomsData: {}, currentNumber: 1 };
      }
      if (!this._storageCache.roomsData[roomName]) {
        this._storageCache.roomsData[roomName] = { seat: {}, point: {}, mute: false };
      }
      return this._storageCache.roomsData[roomName];
    } catch (e) {
      return { seat: {}, point: {}, mute: false };
    }
  }

  async _findAllSeatsForUser(username) {
    try {
      if (!username) return [];
      await this._ensureCacheInitialized();
      const roomsData = this._storageCache?.roomsData || {};
      const found = [];

      for (const [roomName, roomBucket] of Object.entries(roomsData)) {
        if (!roomBucket?.seat) continue;
        for (const [seatStr, data] of Object.entries(roomBucket.seat)) {
          if (data?.namauser === username) {
            const seatNum = parseInt(seatStr, 10);
            if (!isNaN(seatNum)) {
              found.push({
                room: roomName,
                seat: seatNum,
                isMulti: data.isMulti === true
              });
            }
          }
        }
      }
      return found;
    } catch (e) {
      return [];
    }
  }

  async _deleteSeatInRoom(roomName, seatNumber, force = false) {
    const locked = await this._withLock(
      this._roomWriteLocks,
      `write_${roomName}`,
      async () => {
        try {
          const roomBucket = await this._getRoomBucket(roomName);
          if (!roomBucket) return false;

          const seatData = roomBucket.seat?.[seatNumber];
          if (!force && seatData?.isMulti === true) return false;

          const removedUsername = seatData?.namauser;
          const removedIsMulti = seatData?.isMulti === true;

          if (this.db) {
            try {
              await _withTimeout(
                this.db
                  .prepare(`DELETE FROM ${TABLE_NAME} WHERE key IN (?, ?)`)
                  .bind(`seat_${roomName}_${seatNumber}`, `point_${roomName}_${seatNumber}`)
                  .run(),
                C.D1_DELETE_TIMEOUT_MS, 'deleteSeatPoint'
              );
            } catch (e) {}
          }

          if (roomBucket.seat) delete roomBucket.seat[seatNumber];
          if (roomBucket.point) delete roomBucket.point[seatNumber];

          if (removedUsername) {
            this._removeUserIndex(removedUsername);
            if (removedIsMulti) {
              await this._deleteUserNoimgCache(removedUsername);
              await this._deleteUserColorCache(removedUsername);
            }
          }

          if (!this._isRestoring) {
            this.broadcast(roomName, ["removeKursi", roomName, seatNumber]);
          }
          await this.updateRoomCount(roomName);
          return true;
        } catch (e) {
          return false;
        }
      },
      C.LOCK_TIMEOUT
    );
    return locked === true;
  }

  async _updateSeatInRoom(roomName, seatNumber, seatData) {
    const locked = await this._withLock(
      this._roomWriteLocks,
      `write_${roomName}`,
      async () => {
        try {
          const roomBucket = await this._getRoomBucket(roomName);
          if (!roomBucket) return false;

          if (!seatData || !seatData.namauser || String(seatData.namauser).trim() === '') {
            const oldSeat = roomBucket.seat?.[seatNumber];
            const oldUser = oldSeat?.namauser;
            const oldIsMulti = oldSeat?.isMulti === true;

            try { await this._saveSeat(roomName, seatNumber, null); } catch (e) {}

            if (roomBucket.seat) delete roomBucket.seat[seatNumber];
            if (roomBucket.point) delete roomBucket.point[seatNumber];

            if (oldUser) {
              this._removeUserIndex(oldUser);
              if (oldIsMulti) {
                this._deleteUserNoimgCache(oldUser).catch(() => {});
                this._deleteUserColorCache(oldUser).catch(() => {});
              }
            }
            return true;
          }

          const username = seatData.namauser;

          await this._ensureCacheInitialized();
          const roomsData = this._storageCache?.roomsData || {};

          for (const [rName, rBucket] of Object.entries(roomsData)) {
            if (!rBucket?.seat) continue;

            for (const [sStr, data] of Object.entries(rBucket.seat)) {
              if (data?.namauser !== username) continue;

              const sNum = parseInt(sStr, 10);
              if (isNaN(sNum)) continue;

              if (rName === roomName && sNum === seatNumber) continue;

              if (data.isMulti === true) continue;

              if (this.db) {
                try {
                  await _withTimeout(
                    this.db
                      .prepare(`DELETE FROM ${TABLE_NAME} WHERE key IN (?, ?)`)
                      .bind(`seat_${rName}_${sNum}`, `point_${rName}_${sNum}`)
                      .run(),
                    C.D1_DELETE_TIMEOUT_MS, 'deleteOtherSeat'
                  );
                } catch (e) {}
              }

              delete rBucket.seat[sNum];
              if (rBucket.point) delete rBucket.point[sNum];

              if (!this._isRestoring) {
                this.broadcast(rName, ["removeKursi", rName, sNum]);
                this.updateRoomCount(rName).catch(() => {});
              }
            }
          }

          const oldSeat = roomBucket.seat?.[seatNumber];
          const finalSeatData = { ...seatData };
          if (oldSeat?.isMulti === true && finalSeatData.isMulti !== true) {
            finalSeatData.isMulti = true;
          }

          try { await this._saveSeat(roomName, seatNumber, finalSeatData); } catch (e) {}

          if (!roomBucket.seat) roomBucket.seat = {};
          roomBucket.seat[seatNumber] = finalSeatData;
          this._setUserIndex(finalSeatData.namauser, roomName, seatNumber, finalSeatData.isMulti);

          if (finalSeatData.isMulti === true) {
            const noimg = parseInt(finalSeatData.noimageUrl, 10);
            if (!isNaN(noimg) && noimg > 0) {
              await this._setUserNoimgCache(finalSeatData.namauser, noimg);
            }
          }

          return true;
        } catch (e) {
          return false;
        }
      },
      C.LOCK_TIMEOUT
    );
    return locked === true;
  }

  async _updatePointInRoom(roomName, seatNumber, pointData) {
    try {
      const roomBucket = await this._getRoomBucket(roomName);
      if (!roomBucket) return false;

      if (!roomBucket.point) roomBucket.point = {};
      const isEmpty = !pointData || (pointData.x === 0 && pointData.y === 0 && !pointData.fast);
      if (isEmpty) {
        delete roomBucket.point[seatNumber];
        this._schedulePointSave(roomName, seatNumber, null);
      } else {
        const safePoint = {
          x: Number.isFinite(Number(pointData.x)) ? Number(pointData.x) : 0,
          y: Number.isFinite(Number(pointData.y)) ? Number(pointData.y) : 0,
          fast: !!pointData.fast
        };
        roomBucket.point[seatNumber] = safePoint;
        this._schedulePointSave(roomName, seatNumber, safePoint);
      }
      return true;
    } catch (e) {
      return false;
    }
  }

  async _updateMuteInRoom(roomName, muted) {
    try {
      const roomBucket = await this._getRoomBucket(roomName);
      if (!roomBucket) return false;
      roomBucket.mute = muted;
      await this._saveMute(roomName, muted);
      return true;
    } catch (e) {
      return false;
    }
  }

  async _getRoomData(roomName) {
    try {
      await this._ensureCacheInitialized();
      return this._storageCache?.roomsData?.[roomName] || null;
    } catch (e) {
      return null;
    }
  }

  async _getSeatData(roomName, seatNumber) {
    try {
      await this._ensureCacheInitialized();
      const roomBucket = this._storageCache?.roomsData?.[roomName];
      if (!roomBucket || !roomBucket.seat) return null;
      return roomBucket.seat[seatNumber] || null;
    } catch (e) {
      return null;
    }
  }

  async _getRoomCount(roomName) {
    try {
      await this._ensureCacheInitialized();
      const roomBucket = this._storageCache?.roomsData?.[roomName];
      if (!roomBucket || !roomBucket.seat) return 0;

      let count = 0;
      for (const seat in roomBucket.seat) {
        const uname = roomBucket.seat[seat]?.namauser;
        if (uname && String(uname).trim() !== '') count++;
      }
      return count;
    } catch (e) {
      return 0;
    }
  }

  async _findUserInAnyRoom(username) {
    try {
      if (!username) return null;

      const cached = this._userIndex?.get(username);
      if (cached) {
        await this._ensureCacheInitialized();
        const roomBucket = this._storageCache?.roomsData?.[cached.room];
        const seatData = roomBucket?.seat?.[cached.seat];
        if (seatData?.namauser === username) {
          return {
            room: cached.room,
            seat: cached.seat,
            isMulti: seatData.isMulti === true
          };
        }
        this._userIndex.delete(username);
      }

      const allSeats = await this._findAllSeatsForUser(username);
      if (allSeats.length === 0) return null;

      const multiSeat = allSeats.find(s => s.isMulti === true);
      const result = multiSeat || allSeats[0];

      this._setUserIndex(username, result.room, result.seat, result.isMulti);

      return result;
    } catch (e) {
      return null;
    }
  }

  async _ensureCacheInitialized() {
    try {
      if (this._cacheInitialized && this._storageCache) {
        return this._storageCache;
      }

      if (this._cacheLoading && this._cacheLoadingPromise) {
        try {
          await this._cacheLoadingPromise;
        } catch (e) {}
        return this._storageCache || { roomsData: {}, currentNumber: 1 };
      }

      if (this._restorePromise && !this._restoreDone) {
        try {
          await _withTimeout(this._restorePromise, C.CACHE_LOAD_TIMEOUT, 'ensureCacheRestore');
        } catch (e) {
          if (!this._cacheInitialized) {
            this._storageCache = this._storageCache || { roomsData: {}, currentNumber: 1 };
            this._cacheInitialized = true;
            this._restoreFailed = true;
          }
        }
        return this._storageCache || { roomsData: {}, currentNumber: 1 };
      }

      this._cacheLoading = true;
      this._cacheLoadingPromise = this._loadFromStorage()
        .then(result => {
          this._storageCache = result;
          this._cacheInitialized = true;
          return result;
        })
        .catch(() => {
          this._cacheInitialized = true;
          if (!this._storageCache) {
            this._storageCache = { roomsData: {}, currentNumber: 1 };
          }
          return this._storageCache;
        })
        .finally(() => {
          this._cacheLoading = false;
          this._cacheLoadingPromise = null;
        });

      try {
        await this._cacheLoadingPromise;
      } catch (e) {}

      return this._storageCache || { roomsData: {}, currentNumber: 1 };
    } catch (e) {
      return this._storageCache || { roomsData: {}, currentNumber: 1 };
    }
  }

  async _updateKursi(roomName, seat, data) {
    try {
      await this._ensureCacheInitialized();

      if (!this._storageCache) {
        this._storageCache = { roomsData: {}, currentNumber: 1 };
      }
      if (!this._storageCache.roomsData[roomName]) {
        this._storageCache.roomsData[roomName] = { seat: {}, point: {}, mute: false };
      }
      const roomBucket = this._storageCache.roomsData[roomName];
      if (!roomBucket.seat) roomBucket.seat = {};

      const updatedSeat = {
        namauser: data.namauser,
        isMulti: data.isMulti,
        noimageUrl: data.noimageUrl,
        color: data.color,
        itembawah: data.itembawah,
        itematas: data.itematas,
        vip: data.vip,
        viptanda: data.viptanda
      };

      roomBucket.seat[seat] = updatedSeat;
      if (updatedSeat.namauser) {
        this._setUserIndex(updatedSeat.namauser, roomName, seat, updatedSeat.isMulti);
      }

      try { await this._saveSeat(roomName, seat, updatedSeat); } catch (e) {}

      return { success: true, data: updatedSeat, room: roomName, seat };
    } catch (e) {
      return { success: false, error: e.message };
    }
  }

  async _updatePointDirect(roomName, seat, x, y, fast) {
    try {
      await this._ensureCacheInitialized();
      if (!this._storageCache) {
        this._storageCache = { roomsData: {}, currentNumber: 1 };
      }
      if (!this._storageCache.roomsData[roomName]) {
        this._storageCache.roomsData[roomName] = { seat: {}, point: {}, mute: false };
      }

      const roomBucket = this._storageCache.roomsData[roomName];
      if (!roomBucket.point) roomBucket.point = {};

      const pointData = {
        x: Number.isFinite(Number(x)) ? Number(x) : 0,
        y: Number.isFinite(Number(y)) ? Number(y) : 0,
        fast: !!fast
      };
      const isEmpty = pointData.x === 0 && pointData.y === 0 && !pointData.fast;

      if (isEmpty) {
        delete roomBucket.point[seat];
        this._schedulePointSave(roomName, seat, null);
      } else {
        roomBucket.point[seat] = pointData;
        this._schedulePointSave(roomName, seat, pointData);
      }

      // Tidak menunggu D1: cache langsung siap dibaca dan caller dapat broadcast.
      return true;
    } catch (e) {
      return false;
    }
  }

  async _removeUserFromRoom(username, roomName, force = false) {
    try {
      if (!username || !roomName) return false;
      await this._ensureCacheInitialized();
      const roomBucket = this._storageCache?.roomsData?.[roomName];
      if (!roomBucket?.seat) return false;

      let seat = null;
      for (const [s, data] of Object.entries(roomBucket.seat)) {
        if (data?.namauser === username) {
          seat = parseInt(s, 10);
          break;
        }
      }
      if (!seat) return false;
      return await this._deleteSeatInRoom(roomName, seat, force);
    } catch (e) {
      return false;
    }
  }

  _cleanupMultiTracking(username, oldRoom, keepWs = null) {
    try {
      if (!username) return;
      for (const [wsKey, data] of (this.wsActiveMulti || new Map())) {
        if (data?.username === username && (!keepWs || wsKey !== keepWs)) {
          try { this.wsActiveMulti.delete(wsKey); } catch (e) {}
          const room = data.room || oldRoom;
          if (room) {
            const rc = this.roomClients?.get(room);
            if (rc) try { rc.delete(wsKey); } catch (e) {}
          }
        }
      }
    } catch (e) {}
  }

  async _handleJoin(ws, roomName) {
    try {
      if (!ws?.username || !roomName || !ROOMS_SET.has(roomName) || this.closing || this.isDestroyed) {
        return false;
      }

      const username = ws.username;

      const lastJoin = this._joinCooldown.get(username) || 0;
      if (Date.now() - lastJoin < C.JOIN_COOLDOWN_MS) {
        const existing = await this._findUserInAnyRoom(username);
        if (existing && existing.room === roomName) {
          this.safeSend(ws, ["rooMasuk", existing.seat, roomName]);
          return true;
        }
        this.safeSend(ws, ["needJoinRoom"]);
        return false;
      }
      this._joinCooldown.set(username, Date.now());

      const res = await this._withLock(
        this._userJoinLock,
        `join_user_${username}`,
        async () => {
          return await this._withLock(
            this._roomLocks,
            `room_${roomName}`,
            async () => {
              return await this._joinInternal(ws, roomName, username);
            },
            C.ROOM_LOCK_TIMEOUT
          );
        },
        C.USER_JOIN_LOCK_TIMEOUT
      );
      return res === true;
    } catch (e) {
      return false;
    }
  }

  async _joinInternal(ws, roomName, username) {
    try {
      const existing = await this._findUserInAnyRoom(username);
      const wasMulti = existing?.isMulti === true;

      if (existing && existing.room === roomName) {
        ws.username = username;
        ws.room = roomName;
        ws.roomname = roomName;
        ws.idtarget = username;
        ws._room = roomName;
        ws._username = username;
        ws._joinedAt = Date.now();

        try {
          const att = this._getAttachment(ws);
          att.username = username;
          att.seatInfo = { room: roomName, seat: existing.seat };
          this._setAttachment(ws, att);
        } catch (e) {}

        const roomClients = this.roomClients.get(roomName);
        if (roomClients && !roomClients.has(ws)) {
          try { roomClients.add(ws); } catch (e) {}
        }

        if (wasMulti) {
          try { this.wsActiveMulti.set(ws, { username, room: roomName }); } catch (e) {}
        }

        this.safeSend(ws, ["rooMasuk", existing.seat, roomName]);
        this.safeSend(ws, ["numberKursiSaya", existing.seat]);
        this.safeSend(ws, ["currentNumber", this.currentNumber]);

        return true;
      }

      if (existing) {
        await this._wipeUserEverywhere(username);

        try {
          const att = this._getAttachment(ws);
          att.seatInfo = null;
          this._setAttachment(ws, att);
        } catch (e) {}
      }

      await this._ensureCacheInitialized();

      let roomBucket = this._storageCache?.roomsData?.[roomName];
      if (!roomBucket) {
        roomBucket = { seat: {}, point: {}, mute: false };
        if (!this._storageCache) this._storageCache = { roomsData: {}, currentNumber: 1 };
        this._storageCache.roomsData[roomName] = roomBucket;
      }
      if (!roomBucket.seat) roomBucket.seat = {};
      if (!roomBucket.point) roomBucket.point = {};

      let seat = null;
      for (const [s, data] of Object.entries(roomBucket.seat)) {
        if (data?.namauser === username) {
          seat = parseInt(s, 10);
          break;
        }
      }

      if (!seat) {
        const seatCount = Object.values(roomBucket.seat).filter(s => s?.namauser).length;
        if (seatCount >= C.MAX_SEATS) {
          this.safeSend(ws, ["roomFull", roomName]);
          return false;
        }

        for (let s = 1; s <= C.MAX_SEATS; s++) {
          if (!roomBucket.seat[s]) {
            seat = s;
            break;
          }
        }

        if (!seat) {
          this.safeSend(ws, ["roomFull", roomName]);
          return false;
        }

        const newSeat = {
          noimageUrl: "",
          namauser: username,
          color: "",
          itembawah: 0,
          itematas: 0,
          vip: 0,
          viptanda: 0,
          isMulti: wasMulti
        };

        await this._updateSeatInRoom(roomName, seat, newSeat);
      }

      ws.username = username;
      ws.room = roomName;
      ws.roomname = roomName;
      ws.idtarget = username;
      ws._room = roomName;
      ws._username = username;
      ws._joinedAt = Date.now();

      try {
        const att = this._getAttachment(ws);
        att.username = username;
        att.seatInfo = { room: roomName, seat: seat };
        this._setAttachment(ws, att);
      } catch (e) {}

      if (wasMulti) {
        try { this.wsActiveMulti.set(ws, { username, room: roomName }); } catch (e) {}
      }

      for (const [otherRoom, clients] of this.roomClients) {
        if (otherRoom !== roomName && clients) {
          try { clients.delete(ws); } catch (e) {}
        }
      }
      const roomClients = this.roomClients.get(roomName);
      if (roomClients && !roomClients.has(ws)) {
        try { roomClients.add(ws); } catch (e) {}
      }

      const muteStatus = roomBucket.mute || false;

      this.safeSend(ws, ["rooMasuk", seat, roomName]);
      this.safeSend(ws, ["numberKursiSaya", seat]);
      this.safeSend(ws, ["muteTypeResponse", muteStatus, roomName]);
      this.safeSend(ws, ["currentNumber", this.currentNumber]);

      const st = this._getMultyState(roomName);

      if (st.running) {
        if (!st.loopTimer) {
          this._startMultyLoop(roomName);
        }
        this.safeSend(ws, ["multyStatus", true, st.index, st.chatList.length, roomName]);
        this.safeSend(ws, ["multyNumber", st.numberNext, roomName]);
        this.safeSend(ws, ["multyRoom", roomName]);
      } else if (st.chatList.length > 0) {
        this.safeSend(ws, ["multyStatus", false, st.index, st.chatList.length, roomName]);
        this.safeSend(ws, ["multyNumber", st.numberNext, roomName]);
      }

      await this.updateRoomCount(roomName);

      try {
        const att = this._getAttachment(ws);
        att.pendingStateSend = Date.now();
        att.pendingStateRoom = roomName;
        att.pendingStateUsername = username;
        this._setAttachment(ws, att);
      } catch (e) {}

      // FIX [L1]: gunakan _trackTimeout agar terkelola & dibersihkan saat destroy
      this._trackTimeout(async () => {
        if (!ws || ws.readyState !== 1) return;
        const att = this._getAttachment(ws);
        if (!att.pendingStateSend) return;
        att.pendingStateSend = null;
        att.pendingStateRoom = null;
        att.pendingStateUsername = null;
        this._setAttachment(ws, att);
        await this.sendAllStateTo(ws, roomName, true);
      }, 1000);

      return true;
    } catch (e) {
      return false;
    }
  }

  async _handleMultiJoin(ws, multiUsername, multiRoomname) {
    try {
      if (!multiUsername || !multiRoomname || !ROOMS_SET.has(multiRoomname)) return false;

      return await this._withLock(
        this._userJoinLock,
        `join_user_${multiUsername}`,
        () => this._handleMultiJoinInternal(ws, multiUsername, multiRoomname),
        C.USER_JOIN_LOCK_TIMEOUT
      );
    } catch (e) {
      return false;
    }
  }

  async _handleMultiJoinInternal(ws, multiUsername, multiRoomname) {
    try {
      await this._ensureCacheInitialized();

      await this._lightDeleteAllSeatsForUser(multiUsername, { forceMulti: true });

      let roomBucket = this._storageCache?.roomsData?.[multiRoomname];
      if (!roomBucket) {
        roomBucket = { seat: {}, point: {}, mute: false };
        if (!this._storageCache) this._storageCache = { roomsData: {}, currentNumber: 1 };
        this._storageCache.roomsData[multiRoomname] = roomBucket;
      }
      if (!roomBucket.seat) roomBucket.seat = {};

      let seat = null;
      for (const [s, data] of Object.entries(roomBucket.seat)) {
        if (data?.namauser === multiUsername && data.isMulti === true) {
          seat = parseInt(s, 10);
          break;
        }
      }

      if (!seat) {
        const seatCount = Object.values(roomBucket.seat).filter(s => s?.namauser).length;
        if (seatCount >= C.MAX_SEATS) return false;

        for (let s = 1; s <= C.MAX_SEATS; s++) {
          if (!roomBucket.seat[s]) {
            seat = s;
            break;
          }
        }
        if (!seat) return false;

        const newSeat = {
          noimageUrl: "",
          namauser: multiUsername,
          color: "",
          itembawah: 0,
          itematas: 0,
          vip: 0,
          viptanda: 0,
          isMulti: true
        };
        await this._updateSeatInRoom(multiRoomname, seat, newSeat);
      }

      try {
        const currentSeat = roomBucket.seat?.[seat];
        if (currentSeat?.namauser === multiUsername) {
          const noimg = parseInt(currentSeat.noimageUrl, 10);
          if (!isNaN(noimg) && noimg > 0) {
            await this._setUserNoimgCache(multiUsername, noimg);
          }
        }
      } catch (e) {}

      try {
        const st = this._getMultyState(multiRoomname);
        if (st.running) {
          if (!st.loopTimer) {
            this._startMultyLoop(multiRoomname);
          }
          this.broadcast(multiRoomname, ["multyStatus", true, st.index, st.chatList.length, multiRoomname]);
          this.broadcast(multiRoomname, ["multyNumber", st.numberNext, multiRoomname]);
        }
      } catch (e) {}

      try { await this.updateRoomCount(multiRoomname); } catch (e) {}

      return { room: multiRoomname, seat: seat };
    } catch (e) {
      return false;
    }
  }

  async _handleMultiJoin2(ws, multiUsername, multiRoomname) {
    try {
      if (!multiUsername || !multiRoomname || !ROOMS_SET.has(multiRoomname)) return false;

      return await this._withLock(
        this._userJoinLock,
        `join_user_${multiUsername}`,
        () => this._handleMultiJoin2Internal(ws, multiUsername, multiRoomname),
        C.USER_JOIN_LOCK_TIMEOUT
      );
    } catch (e) {
      return false;
    }
  }

  async _handleMultiJoin2Internal(ws, multiUsername, multiRoomname) {
    try {
      await this._ensureCacheInitialized();

      let roomBucket = this._storageCache?.roomsData?.[multiRoomname];
      if (!roomBucket) {
        roomBucket = { seat: {}, point: {}, mute: false };
        if (!this._storageCache) this._storageCache = { roomsData: {}, currentNumber: 1 };
        this._storageCache.roomsData[multiRoomname] = roomBucket;
      }
      if (!roomBucket.seat) roomBucket.seat = {};

      let seat = null;
      for (const [s, data] of Object.entries(roomBucket.seat)) {
        if (data?.namauser === multiUsername && data.isMulti === true) {
          seat = parseInt(s, 10);
          break;
        }
      }

      if (!seat) {
        const seatCount = Object.values(roomBucket.seat).filter(s => s?.namauser).length;
        if (seatCount >= C.MAX_SEATS) return false;

        for (let s = 1; s <= C.MAX_SEATS; s++) {
          if (!roomBucket.seat[s]) {
            seat = s;
            break;
          }
        }
        if (!seat) return false;

        const newSeat = {
          noimageUrl: "",
          namauser: multiUsername,
          color: "",
          itembawah: 0,
          itematas: 0,
          vip: 0,
          viptanda: 0,
          isMulti: true
        };
        await this._updateSeatInRoom(multiRoomname, seat, newSeat);
      }

      try {
        const currentSeat = roomBucket.seat?.[seat];
        if (currentSeat?.namauser === multiUsername) {
          const noimg = parseInt(currentSeat.noimageUrl, 10);
          if (!isNaN(noimg) && noimg > 0) {
            await this._setUserNoimgCache(multiUsername, noimg);
          }
        }
      } catch (e) {}

      try {
        const st = this._getMultyState(multiRoomname);
        if (st.running) {
          if (!st.loopTimer) {
            this._startMultyLoop(multiRoomname);
          }
          this.broadcast(multiRoomname, ["multyStatus", true, st.index, st.chatList.length, multiRoomname]);
          this.broadcast(multiRoomname, ["multyNumber", st.numberNext, multiRoomname]);
        }
      } catch (e) {}

      try { await this.updateRoomCount(multiRoomname); } catch (e) {}

      return { room: multiRoomname, seat: seat };
    } catch (e) {
      return false;
    }
  }

  async _cancelPendingPointSavesForUser(username) {
    if (!username) return;
    try {
      await this._ensureCacheInitialized();
      const keys = new Set();
      const roomsData = this._storageCache?.roomsData || {};

      for (const [roomName, roomBucket] of Object.entries(roomsData)) {
        if (!roomBucket?.seat) continue;
        for (const [seatStr, seatData] of Object.entries(roomBucket.seat)) {
          if (seatData?.namauser !== username) continue;
          const seatNumber = parseInt(seatStr, 10);
          if (!Number.isNaN(seatNumber)) keys.add(`point_${roomName}_${seatNumber}`);
        }
      }

      // Hapus timer dan pending debounce agar koordinat user tidak ditulis lagi.
      for (const key of keys) {
        const timer = this._pointSaveTimers?.get(key);
        if (timer) this._cleartrackedTimeout(timer);
        this._pointSaveTimers?.delete(key);
        this._pendingPointSaves?.delete(key);
      }

      // Tunggu write yang sudah mulai, lalu wipe D1 setelahnya.
      const running = [];
      for (const key of keys) {
        const chain = this._pointSaveChains?.get(key);
        if (chain) running.push(chain.catch(() => {}));
      }
      if (running.length) await Promise.allSettled(running);

      // Cek sekali lagi untuk pending yang mungkin muncul saat write berjalan.
      for (const key of keys) {
        const timer = this._pointSaveTimers?.get(key);
        if (timer) this._cleartrackedTimeout(timer);
        this._pointSaveTimers?.delete(key);
        this._pendingPointSaves?.delete(key);
      }
    } catch (e) {
      this._handleError?.('_cancelPendingPointSavesForUser', e);
    }
  }

  async _cleanupUserCompletely(ws, options = {}) {
    const result = { removedSeats: [] };
    if (!ws) return result;

    let state = _wsCleanupState.get(ws);
    if (!state) {
      state = { cleanupDone: false, cleaning: false };
      try { _wsCleanupState.set(ws, state); } catch (e) {}
    }
    if (state.cleanupDone || state.cleaning) return result;
    state.cleaning = true;
    ws._cleaning = true;

    let username = ws.username || ws._username;
    if (!username) {
      try {
        const att = this._getAttachment(ws);
        username = att?.username || null;
      } catch (e) {}
    }
    if (!username) {
      for (const [user, conns] of (this.userConnections || new Map())) {
        if (conns?.has?.(ws)) { username = user; break; }
      }
    }

    try {
      if (username) {
        if (!this._userCleanupLocks) this._userCleanupLocks = new Map();
        const activeCleanup = this._userCleanupLocks.get(username);
        if (activeCleanup) {
          await activeCleanup;
        } else {
          const cleanupPromise = (async () => {
            // Disconnect satu socket mengakhiri seluruh sesi username ini.
            // Tandai dan tutup semua socket lain agar tidak bisa membuat data baru.
            const userSockets = new Set(this.userConnections?.get(username) || []);
            userSockets.add(ws);
            for (const [, clients] of (this.roomClients || new Map())) {
              for (const client of clients || []) {
                if (client === ws || client?.username === username || client?._username === username) {
                  userSockets.add(client);
                }
              }
            }
            for (const client of (this.wsSet || [])) {
              let attachmentUsername = null;
              try { attachmentUsername = this._getAttachment(client)?.username || null; } catch (e) {}
              if (client === ws || client?.username === username || client?._username === username
                || attachmentUsername === username) {
                userSockets.add(client);
              }
            }

            for (const client of userSockets) {
              try { client._closing = true; client._cleaning = true; } catch (e) {}
            }

            // Pastikan debounce/write koordinat selesai sebelum data kursi dihapus.
            await this._cancelPendingPointSavesForUser(username);

            // Hapus seluruh kursi, posisi, indeks, cache profil, termasuk data multi.
            result.removedSeats = await this._wipeUserEverywhere(username);

            // Hapus seluruh referensi koneksi username ini; tidak ada koneksi lain
            // yang boleh mempertahankan data atau menghidupkan kembali sesi lama.
            try { this.userConnections?.delete(username); } catch (e) {}
            for (const client of userSockets) {
              for (const [, clients] of (this.roomClients || new Map())) {
                try { clients.delete(client); } catch (e) {}
              }
              try { this.wsSet?.delete(client); } catch (e) {}
              try { this.wsActiveMulti?.delete(client); } catch (e) {}
              const clientState = _wsCleanupState.get(client);
              if (clientState) {
                clientState.cleanupDone = true;
                clientState.cleaning = false;
              } else {
                try { _wsCleanupState.set(client, { cleanupDone: true, cleaning: false }); } catch (e) {}
              }
              try { client._cleaning = false; } catch (e) {}
              if (client !== ws && !this.isDestroyed && client.readyState === 1) {
                try { client.close(1000, 'User session removed'); } catch (e) {}
              }
            }

            this._onlineUsersCache = null;
            this._onlineUsersCacheTime = 0;
            this._roomCountsCache = null;
            this._roomCountsCacheTime = 0;
          })();

          this._userCleanupLocks.set(username, cleanupPromise);
          try {
            await cleanupPromise;
          } finally {
            if (this._userCleanupLocks.get(username) === cleanupPromise) {
              this._userCleanupLocks.delete(username);
            }
          }
        }
      } else {
        // Username tidak diketahui: bersihkan set koneksi untuk socket ini saja.
        for (const [, clients] of (this.roomClients || new Map())) {
          try { clients.delete(ws); } catch (e) {}
        }
        try { this.wsSet?.delete(ws); } catch (e) {}
        try { this.wsActiveMulti?.delete(ws); } catch (e) {}
      }

      if (!this.isDestroyed && !options.skipClose && ws.readyState === 1) {
        try { ws.close(1000, 'Cleanup'); } catch (e) {}
      }
      state.cleanupDone = true;
    } catch (e) {
      this._handleError?.('_cleanupUserCompletely', e);
      // Jangan tandai selesai jika penghapusan gagal; event berikutnya boleh retry.
      state.cleanupDone = false;
    } finally {
      state.cleaning = false;
      ws._cleaning = false;
    }

    return result;
  }

  async webSocketClose(ws) {
    try {
      if (!ws) return;
      ws._closing = true;
      await this._cleanupUserCompletely(ws, { skipClose: true });
    } catch (e) {}
  }

  async webSocketError(ws) {
    try {
      if (!ws) return;
      ws._closing = true;
      await this._cleanupUserCompletely(ws, { skipClose: true });
    } catch (e) {}
  }

  // FIX [L2]: pakai _withTimeout agar timer selalu di-clear
  async webSocketMessage(ws, msg) {
    try {
      if (!ws) return;

      if (!ws._msgQueueLen) ws._msgQueueLen = 0;
      if (ws._msgQueueLen >= C.MAX_WS_MSG_QUEUE) {
        this.safeSend(ws, ["error", "Too many messages"]);
        return;
      }

      if (!ws._msgQueue) ws._msgQueue = Promise.resolve();

      ws._msgQueueLen++;
      ws._msgQueue = ws._msgQueue
        .then(() => _withTimeout(
          this._webSocketMessageInternal(ws, msg),
          C.WS_MSG_TIMEOUT_MS,
          'WS message'
        ))
        .catch(() => {})
        .finally(() => {
          ws._msgQueueLen = Math.max(0, (ws._msgQueueLen || 1) - 1);
        });

      return ws._msgQueue;
    } catch (e) {
      this._handleError('webSocketMessage', e);
    }
  }

  async _webSocketMessageInternal(ws, msg) {
    try {
      if (!this._restored && !this._restorePromise) {
        this._restorePromise = this._restoreWithRetry();
      }

      if (!ws || ws._closing || this.closing || this.isDestroyed || ws._cleaning) return;

      if ((!ws.username && !ws._username) || (!ws.room && !ws.roomname && !ws._room)) {
        try {
          const att = this._getAttachment(ws);
          if (att?.username) {
            const found = await this._findUserInAnyRoom(att.username);
            if (found) {
              ws.username = att.username;
              ws._username = att.username;
              ws.room = found.room;
              ws.roomname = found.room;
              ws._room = found.room;
              ws.idtarget = att.username;

              let conns = this.userConnections.get(att.username);
              if (!conns) {
                conns = new Set();
                this.userConnections.set(att.username, conns);
              }
              conns.add(ws);

              const rc = this.roomClients.get(found.room);
              if (rc) rc.add(ws);

              const st = _wsCleanupState.get(ws);
              if (st) {
                st.cleanupDone = false;
                st.cleaning = false;
              } else {
                _wsCleanupState.set(ws, { cleanupDone: false, cleaning: false });
              }
            }
          }
        } catch (e) {}
      }

      let attachment = null;
      try {
        attachment = ws.deserializeAttachment ? ws.deserializeAttachment() : null;
      } catch (e) {
        attachment = null;
      }

      if (!this._restored || this._isRestoring) {
        if (!this._pendingEvents) this._pendingEvents = [];

        if (this._pendingEvents.length >= C.MAX_PENDING_EVENTS) {
          try {
            this.safeSend(ws, ["error", "Server busy"]);
          } catch (e) {}
          return;
        }

        this._pendingEvents.push({
          ws,
          message: msg,
          timestamp: Date.now(),
          wsId: ws._wsId || Date.now(),
          attachment: attachment
        });

        return;
      }

      try {
        await this.handleMessage(ws, msg);
      } catch (e) {
        this._handleError('webSocketMessage', e);
      }
    } catch (e) {
      this._handleError('webSocketMessage', e);
    }
  }

  async _processPendingEvents() {
    try {
      if (!this._pendingEvents || this._pendingEvents.length === 0) return;
      if (this._processingPending) return;

      this._processingPending = true;
      const startTime = Date.now();

      try {
        while (this._pendingEvents.length > 0 && !this.closing && !this.isDestroyed) {
          if (Date.now() - startTime > C.PENDING_PROCESS_TIMEOUT_MS) {
            if (this._pendingEvents.length > 0 && !this.closing && !this.isDestroyed) {
              this._trackTimeout(async () => {
                if (!this.isDestroyed && !this.closing) {
                  await this._processPendingEvents();
                }
              }, 100);
            }
            break;
          }

          const events = this._pendingEvents.splice(0, 10);
          if (events.length === 0) break;

          for (const evt of events) {
            try {
              let ws = evt.ws;

              if (!ws || ws.readyState !== 1) {
                const wsId = evt.wsId;
                if (wsId) {
                  let found = false;
                  for (const w of (this.wsSet || new Set())) {
                    if (w._wsId === wsId || w === ws) {
                      ws = w;
                      found = true;
                      break;
                    }
                  }
                  if (!found) continue;
                } else {
                  continue;
                }
              }

              if (!ws || ws.readyState !== 1 || ws._closing || ws._cleaning) continue;

              try {
                if (evt.attachment) {
                  this._setAttachment(ws, evt.attachment);
                  if (evt.attachment.username) {
                    ws.username = evt.attachment.username;
                    ws._username = evt.attachment.username;
                  }
                  if (evt.attachment.room) {
                    ws.room = evt.attachment.room;
                    ws._room = evt.attachment.room;
                  }
                }
              } catch (e) {}

              try {
                await this.handleMessage(ws, evt.message);
              } catch (e) {
                this._handleError('processPendingEvent', e);
              }
            } catch (e) {
              this._handleError('processPendingEvent', e);
            }
          }

          await new Promise(resolve => setTimeout(resolve, 0));
        }
      } finally {
        this._processingPending = false;
      }
    } catch (e) {
      this._handleError('_processPendingEvents', e);
    }
  }

  async _processEventQueue() {
    try {
      if (this._processingQueue || this._eventQueue.length === 0) return;
      this._processingQueue = true;

      try {
        const startTime = Date.now();
        let processed = 0;
        const MAX_BATCH = C.PROCESS_BATCH_SIZE || 50;
        const MAX_TIME = C.PROCESS_MAX_TIME_MS || 100;

        while (this._eventQueue.length > 0 && processed < MAX_BATCH) {
          if (Date.now() - startTime > MAX_TIME) break;
          const item = this._eventQueue.shift();
          try {
            await this.handleMessage(item.ws, item.message);
          } catch (e) {
            this._handleError('processQueue', e);
          }
          processed++;
        }

        if (this._eventQueue.length > 0 && !this.closing && !this.isDestroyed) {
          this._trackTimeout(async () => {
            if (!this.isDestroyed && !this.closing) {
              await this._processEventQueue();
            }
          }, 10);
        }
      } finally {
        this._processingQueue = false;
      }
    } catch (e) {
      this._handleError('_processEventQueue', e);
    }
  }

  broadcast(room, msg) {
    try {
      if (this.closing || this.isDestroyed || !room || !msg) return 0;
      const clients = this.roomClients?.get(room);
      if (!clients || clients.size === 0) return 0;

      const msgStr = _safeStringify(msg);
      if (msgStr === null) return 0;

      const toRemove = new Set();
      let sentCount = 0;

      for (const ws of clients) {
        if (!ws) {
          try { toRemove.add(ws); } catch (e) {}
          continue;
        }

        const state = _wsCleanupState.get(ws);
        if (state && state.cleanupDone) {
          try { toRemove.add(ws); } catch (e) {}
          continue;
        }

        let wsRoom = this._getWsRoom(ws);

        if (!wsRoom) {
          try {
            const att = ws.deserializeAttachment?.();
            wsRoom = att?.seatInfo?.room || att?.room;
            if (wsRoom) {
              ws.room = wsRoom;
              ws.roomname = wsRoom;
              ws._room = wsRoom;
            }
          } catch (e) {}
        }

        if (!wsRoom) {
          continue;
        }
        if (wsRoom !== room) {
          try { toRemove.add(ws); } catch (e) {}
          continue;
        }

        try {
          if (ws.readyState === 1 && !ws._closing && !ws._cleaning) {
            ws.send(msgStr);
            sentCount++;
          } else {
            try { toRemove.add(ws); } catch (e) {}
          }
        } catch (e) {
          try { toRemove.add(ws); } catch (e) {}
        }
      }

      if (toRemove.size > 0) {
        for (const ws of toRemove) {
          try {
            clients.delete(ws);
          } catch (e) {}
        }
      }

      return sentCount;
    } catch (e) {
      return 0;
    }
  }

  safeSend(ws, msg) {
    try {
      if (!ws) return false;
      if (ws.readyState !== 1 || ws._closing || ws._cleaning || this.closing || this.isDestroyed) {
        return false;
      }
      const str = _safeStringify(msg);
      if (str === null) return false;
      ws.send(str);
      return true;
    } catch (e) {
      return false;
    }
  }

  async updateRoomCount(room) {
    try {
      if (this.closing || this.isDestroyed || !room) return 0;

      this._roomCountsCache = null;
      this._roomCountsCacheTime = 0;
      this._onlineUsersCache = null;
      this._onlineUsersCacheTime = 0;

      const count = await this._getRoomCount(room);
      this.broadcast(room, ["roomUserCount", room, count]);
      return count;
    } catch (e) {
      return 0;
    }
  }
async sendAllStateTo(ws, room, excludeSelf = false) {
    try {
      if (!ws?.username) return;

      try {
        if (ws.readyState !== 1 || ws._closing || ws._cleaning) {
          return;
        }
      } catch (e) {
        return;
      }

      await this._ensureCacheInitialized();
      const roomBucket = this._storageCache?.roomsData?.[room];
      if (!roomBucket) return;

      try {
        const allSeats = roomBucket.seat || {};
        const allPoints = roomBucket.point || {};

        let selfSeat = null;
        for (const [seat, data] of Object.entries(allSeats)) {
          if (data?.namauser === ws.username) {
            selfSeat = parseInt(seat, 10);
            break;
          }
        }

        let count = 0;
        for (const s of Object.values(allSeats)) {
          if (s?.namauser && String(s.namauser).trim() !== '') count++;
        }
        this.safeSend(ws, ["roomUserCount", room, count]);

        let seatsToSend = allSeats && typeof allSeats === 'object' ? { ...allSeats } : {};
        if (excludeSelf && selfSeat && seatsToSend[selfSeat]) {
          delete seatsToSend[selfSeat];
        }
        this.safeSend(ws, ["allUpdateKursiList", room, seatsToSend]);

        if (allPoints && Object.keys(allPoints).length > 0) {
          let filteredPoints = Object.entries(allPoints).map(([seat, point]) => ({
            seat: parseInt(seat, 10),
            x: point.x || 0,
            y: point.y || 0,
            fast: point.fast ? 1 : 0
          }));

          if (excludeSelf && selfSeat) {
            const selfPoint = allPoints[selfSeat];
            filteredPoints = filteredPoints.filter(p => p.seat !== selfSeat);

            if (selfPoint) {
              this.safeSend(ws, [
                "pointUpdated",
                room,
                selfSeat,
                selfPoint.x || 0,
                selfPoint.y || 0,
                selfPoint.fast ? 1 : 0
              ]);
            }
          }

          if (filteredPoints.length > 0) {
            this.safeSend(ws, ["allPointsList", room, filteredPoints]);
          }
        }
      } catch (e) {}
    } catch (e) {}
  }

  // FIX [L5]: bersihkan semua kursi yatim tanpa skip 2 dari 3
  async _verifyAndCleanupOrphanSeats(liveWsList) {
    try {
      if (this._isRestoring) return 0;

      const elapsed = Date.now() - this._startTime;
      if (elapsed < C.ORPHAN_CLEANUP_GRACE_MS) return 0;

      const hasLiveWs = Array.isArray(liveWsList) && liveWsList.length > 0;
      if (!hasLiveWs) return 0;

      await this._ensureCacheInitialized();
      const roomsData = this._storageCache?.roomsData || {};

      const liveUsernames = new Set();
      for (const ws of (liveWsList || [])) {
        try {
          if (!ws || ws.readyState !== 1) continue;

          let uname = this._getWsUsername(ws);
          if (!uname) {
            try {
              const att = ws.deserializeAttachment?.();
              if (att?.username) uname = att.username;
            } catch (e) {}
          }
          if (!uname) {
            for (const [user, conns] of (this.userConnections || new Map())) {
              if (conns?.has?.(ws)) { uname = user; break; }
            }
          }
          if (uname) liveUsernames.add(uname);
        } catch (e) {}
      }

      const orphanSeats = [];

      for (const [roomName, roomBucket] of Object.entries(roomsData)) {
        if (!ROOMS_SET.has(roomName)) continue;
        if (!roomBucket?.seat) continue;

        for (const [seatStr, seatData] of Object.entries(roomBucket.seat)) {
          if (!seatData?.namauser) continue;
          const seatNum = parseInt(seatStr, 10);
          if (isNaN(seatNum) || seatNum < 1 || seatNum > C.MAX_SEATS) continue;

          const username = seatData.namauser;
          const isMulti = seatData.isMulti === true;

          if (isMulti) continue;
          if (liveUsernames.has(username)) continue;

          orphanSeats.push({ room: roomName, seat: seatNum, username });
        }
      }

      for (const orphan of orphanSeats) {
        const { room, seat, username } = orphan;
        try {
          if (this.db) {
            try {
              await _withTimeout(
                this.db
                  .prepare(`DELETE FROM ${TABLE_NAME} WHERE key IN (?, ?)`)
                  .bind(`seat_${room}_${seat}`, `point_${room}_${seat}`)
                  .run(),
                C.D1_DELETE_TIMEOUT_MS, 'orphanDelete'
              );
            } catch (e) {}
          }

          const roomBucket = this._storageCache?.roomsData?.[room];
          if (roomBucket?.seat) delete roomBucket.seat[seat];
          if (roomBucket?.point) delete roomBucket.point[seat];

          if (username) this._removeUserIndex(username);
        } catch (e) {}
      }

      return orphanSeats.length;
    } catch (e) {
      return 0;
    }
  }

  async _restoreAllState() {
    const startTime = Date.now();
    const MAX_RESTORE_TIME = C.RESTORE_TOTAL_TIMEOUT_MS;

    try {
      this._isRestoring = true;
      this._restoreRemovedSeats = [];
      this._hasBroadcastRemoveKursi = new Set();

      try {
        await _withTimeout(this._loadFromStorage(), 10000, 'loadFromStorage');
        await _withTimeout(this._ensureCacheInitialized(), 10000, 'ensureCache');
      } catch (e) {}

      try {
        const allMulty = await _withTimeout(
          this._loadAllMultyFromTable(),
          C.D1_QUERY_TIMEOUT_MS,
          'loadAllMulty'
        );

        for (const room of ROOMS) {
          const data = allMulty.get(room);
          if (!data) {
            const st = this._getMultyState(room);
            st.running = false;
            continue;
          }

          const { chatList, numberNext, index, running } = data;
          const st = this._getMultyState(room);

          st.chatList = chatList;
          st.numberNext = numberNext;
          st.index = (typeof index === 'number' && index >= 0 && index < chatList.length)
            ? index
            : 0;
          st.running = running === true;
        }

        this._multyRestored = true;
      } catch (e) {
        this._multyRestored = false;
      }

      try {
        if (this._userNoimgCache.size === 0) {
          await this._ensureCacheInitialized();
          const roomsData = this._storageCache?.roomsData || {};
          let rebuilt = 0;
          for (const roomBucket of Object.values(roomsData)) {
            if (!roomBucket?.seat) continue;
            for (const seatData of Object.values(roomBucket.seat)) {
              if (seatData?.namauser && seatData.isMulti === true) {
                const noimg = parseInt(seatData.noimageUrl, 10);
                if (!isNaN(noimg) && noimg > 0) {
                  this._userNoimgCache.set(seatData.namauser, noimg);
                  rebuilt++;
                }
              }
            }
          }
          if (rebuilt > 0) {
            this._scheduleSaveNoimgCache();
          }
        }
      } catch (e) {}

      try {
        await _withTimeout(this._loadUserColorCache(), C.D1_QUERY_TIMEOUT_MS, 'loadColorCache');
      } catch (e) {}

      for (const room of ROOMS) {
        if (!this.roomClients.has(room)) {
          this.roomClients.set(room, new Set());
        }
      }

      try {
        const webSockets = this.ctx?.getWebSockets?.() || [];

        const deadWebSockets = [];
        const liveWebSockets = [];

        for (const ws of webSockets) {
          try {
            if (ws && ws.readyState === 1) {
              liveWebSockets.push(ws);
            } else {
              deadWebSockets.push(ws);
            }
          } catch (e) {
            deadWebSockets.push(ws);
          }
        }

        const batchSize = C.RESTORE_BATCH_SIZE;
        for (let i = 0; i < liveWebSockets.length; i++) {
          if (Date.now() - startTime > MAX_RESTORE_TIME) break;
          if (this.isDestroyed || this.closing) break;

          const ws = liveWebSockets[i];
          try {
            await _withTimeout(
              this._restoreLiveWebSocket(ws),
              C.RESTORE_WS_TIMEOUT_MS,
              'restoreLiveWs'
            );
          } catch (e) {}

          if ((i + 1) % batchSize === 0) {
            await new Promise(resolve => setTimeout(resolve, 0));
          }
        }

        for (const ws of deadWebSockets) {
          if (Date.now() - startTime > MAX_RESTORE_TIME) break;
          if (this.isDestroyed || this.closing) break;
          try {
            try {
              const att = ws.deserializeAttachment?.();
              if (att?.username) {
                ws.username = att.username;
                ws._username = att.username;
              }
              const room = att?.seatInfo?.room || att?.room;
              if (room) {
                ws.room = room;
                ws.roomname = room;
                ws._room = room;
              }
            } catch (e) {}

            await _withTimeout(
              this._cleanupUserCompletely(ws, { skipBroadcast: true, skipClose: true }),
              C.RESTORE_WS_TIMEOUT_MS,
              'cleanupDeadWs'
            );
            try { ws.serializeAttachment({}); } catch (e) {}
          } catch (e) {}
        }

        for (const [user, conns] of this.userConnections) {
          if (conns.size === 0) this.userConnections.delete(user);
        }

        if (this._restoreRemovedSeats?.length) {
          const affectedRooms = new Set();

          for (const item of this._restoreRemovedSeats) {
            const { room, seat } = item;
            const key = `${room}_${seat}`;
            if (this._hasBroadcastRemoveKursi.has(key)) continue;
            this._hasBroadcastRemoveKursi.add(key);
            try {
              this.broadcast(room, ["removeKursi", room, seat]);
              affectedRooms.add(room);
            } catch (e) {}
          }

          for (const room of affectedRooms) {
            try {
              const count = await this._getRoomCount(room);
              this.broadcast(room, ["roomUserCount", room, count]);
            } catch (e) {}
          }
        }

      } catch (e) {

      } finally {
        this._restoreRemovedSeats = [];
        this._hasBroadcastRemoveKursi = new Set();
      }

      this._rebuildUserIndex();

      {
        let i = 0;
        for (const room of ROOMS) {
          if (this.isDestroyed || this.closing) break;
          try {
            const count = await this._getRoomCount(room);
            this.broadcast(room, ["roomUserCount", room, count]);
          } catch (e) {}
          if (++i % C.BROADCAST_BATCH_YIELD === 0) {
            await new Promise(resolve => setTimeout(resolve, 0));
          }
        }
      }

      if (!this.isDestroyed) {
        try {
          if (this.ctx && this.ctx.storage && typeof this.ctx.storage.setAlarm === 'function') {
            let existing = null;
            try {
              const alarmFn = this.ctx.storage.getAlarm;
              if (typeof alarmFn === 'function') {
                existing = await Promise.resolve(alarmFn.call(this.ctx.storage)).catch(() => null);
              }
            } catch (e) {}
            if (existing === null || existing === undefined) {
              await this.ctx.storage.setAlarm(Date.now() + C.NUMBER_INTERVAL_MS);
            }
          }
        } catch (e) {}
      }

      this._restored = true;
      this._restoreDone = true;
      this._restoreFailed = false;
      this._isRestoring = false;

      if (!this._cacheInitialized) {
        this._cacheInitialized = true;
        this._storageCache = this._storageCache || { roomsData: {}, currentNumber: 1 };
      }

      try {
        await _withTimeout(this._processPendingEvents(), 5000, 'processPending');
      } catch (e) {}

      return true;

    } catch (e) {
      this._restored = true;
      this._restoreDone = true;
      this._restoreFailed = true;
      this._isRestoring = false;

      this._restoreRemovedSeats = [];
      this._hasBroadcastRemoveKursi = new Set();

      for (const room of ROOMS) {
        if (this.isDestroyed || this.closing) break;
        try {
          const count = await this._getRoomCount(room);
          this.broadcast(room, ["roomUserCount", room, count]);
        } catch (e) {}
      }

      if (!this.isDestroyed) {
        try {
          if (this.ctx && this.ctx.storage && typeof this.ctx.storage.setAlarm === 'function') {
            let existing = null;
            try {
              const alarmFn = this.ctx.storage.getAlarm;
              if (typeof alarmFn === 'function') {
                existing = await Promise.resolve(alarmFn.call(this.ctx.storage)).catch(() => null);
              }
            } catch (e) {}
            if (existing === null || existing === undefined) {
              await this.ctx.storage.setAlarm(Date.now() + C.NUMBER_INTERVAL_MS);
            }
          }
        } catch (e2) {}
      }

      try {
        await this._processPendingEvents();
      } catch (e) {}

      throw e;
    }
  }

  async _restoreLiveWebSocket(ws) {
    try {
      if (!ws) return;

      let isAlive = false;
      try { isAlive = (ws.readyState === 1); } catch (e) { isAlive = false; }
      if (!isAlive) return;

      try { await this._ensureCacheInitialized(); } catch (e) {}

      const attachment = ws.deserializeAttachment?.();
      if (!attachment?.username) {
        try { ws.close(1000, "No attachment"); } catch (e) {}
        return;
      }

      const multiUsers = Array.isArray(attachment.multiUsers)
        ? attachment.multiUsers.slice()
        : (attachment.username ? [attachment.username] : []);

      let finalRoom = null;
      let finalSeat = null;
      let finalUser = null;
      let finalIsMulti = false;
      let anyValid = false;

      for (const u of multiUsers) {
        const f = this._findUserInCacheOnly(u);
        if (f) {
          anyValid = true;
          finalUser = u;
          finalRoom = f.room;
          finalSeat = f.seat;
          finalIsMulti = f.isMulti === true;
          break;
        }
      }

      if (!finalRoom && attachment.username) {
        const f = this._findUserInCacheOnly(attachment.username);
        if (f) {
          anyValid = true;
          finalUser = attachment.username;
          finalRoom = f.room;
          finalSeat = f.seat;
          finalIsMulti = f.isMulti === true;
        }
      }

      if (!finalRoom) {
        const wasMulti = anyValid || (this.wsActiveMulti?.has(ws) && multiUsers.length > 0);

        if (wasMulti && anyValid) {
          ws.username = attachment.username || null;
          ws._username = ws.username;
          ws.room = null;
          ws._room = null;
          ws.roomname = null;
          ws.idtarget = ws.username;
          ws._closing = false;
          ws._cleaning = false;
          ws._wsId = Date.now() + Math.random();

          const state = _wsCleanupState.get(ws);
          if (state) {
            state.cleanupDone = false;
            state.cleaning = false;
          } else {
            _wsCleanupState.set(ws, { cleanupDone: false, cleaning: false });
          }

          for (const u of multiUsers) {
            let conns = this.userConnections?.get(u);
            if (!conns) {
              conns = new Set();
              try { this.userConnections?.set(u, conns); } catch (e) {}
            }
            if (!conns.has(ws)) {
              try { conns.add(ws); } catch (e) {}
            }
          }

          if (!this.wsSet?.has(ws)) {
            try { this.wsSet?.add(ws); } catch (e) {}
          }

          try {
            const att2 = this._getAttachment(ws);
            att2.username = attachment.username || null;
            att2.multiUsers = multiUsers;
            att2.seatInfo = null;
            this._setAttachment(ws, att2);
          } catch (e) {}

          return;
        }

        try { ws.close(1000, "User not found"); } catch (e) {}
        return;
      }

      ws.username = finalUser;
      ws.room = finalRoom;
      ws.roomname = finalRoom;
      ws.idtarget = finalUser;
      ws._closing = false;
      ws._cleaning = false;
      ws._username = finalUser;
      ws._room = finalRoom;
      ws._wsId = Date.now() + Math.random();

      const state = _wsCleanupState.get(ws);
      if (state) {
        state.cleanupDone = false;
        state.cleaning = false;
      } else {
        _wsCleanupState.set(ws, { cleanupDone: false, cleaning: false });
      }

      const roomClients = this.roomClients?.get(finalRoom);
      if (roomClients && !roomClients.has(ws)) {
        try { roomClients.add(ws); } catch (e) {}
      }

      for (const u of multiUsers) {
        let conns = this.userConnections?.get(u);
        if (!conns) {
          conns = new Set();
          try { this.userConnections?.set(u, conns); } catch (e) {}
        }
        if (!conns.has(ws)) {
          try { conns.add(ws); } catch (e) {}
        }
      }

      if (finalUser) {
        let conns = this.userConnections?.get(finalUser);
        if (!conns) {
          conns = new Set();
          try { this.userConnections?.set(finalUser, conns); } catch (e) {}
        }
        if (!conns.has(ws)) {
          try { conns.add(ws); } catch (e) {}
        }
      }

      if (!this.wsSet?.has(ws)) {
        try { this.wsSet?.add(ws); } catch (e) {}
      }

      if (finalRoom && finalSeat) {
        this._setUserIndex(finalUser, finalRoom, finalSeat, finalIsMulti);

        if (finalIsMulti) {
          try {
            this.wsActiveMulti?.set(ws, { username: finalUser, room: finalRoom });
          } catch (e) {}
        }
      }

      try {
        const st = this._getMultyState(finalRoom);
        if (st.running && !st.loopTimer) {
          this._startMultyLoop(finalRoom);
        }
      } catch (e) {}

      try {
        const att2 = this._getAttachment(ws);
        att2.username = finalUser;
        att2.multiUsers = multiUsers.length > 0 ? multiUsers : [finalUser];
        att2.seatInfo = { room: finalRoom, seat: finalSeat };
        this._setAttachment(ws, att2);
      } catch (e) {}
    } catch (e) {}
  }

  async _handleSetId(ws, username, isNewUser) {
    try {
      if (!ws || !username || typeof username !== 'string' || username.length === 0 || this.closing || this.isDestroyed) {
        try { if (ws?.readyState === 1) ws.close(1000, "Invalid username"); } catch (e) {}
        return;
      }

      const locked = await this._withLock(
        this._userJoinLock,
        `join_user_${username}`,
        async () => {
          // Jika username yang sama sudah terhubung dari socket lama,
          // sesi lama harus dibersihkan sebelum socket baru didaftarkan.
          // Socket baru (ws) sengaja dikecualikan agar tidak ikut terhapus.
          let previousConnections = [];
          try {
            previousConnections = Array.from(this.userConnections?.get(username) || [])
              .filter(client => client && client !== ws);
          } catch (e) {}

          if (previousConnections.length > 0) {
            await this._cleanupUserCompletely(previousConnections[0]);
          }

          const isMultiUser = this._userNoimgCache?.has(username) === true;

          if (!isNewUser && isMultiUser) {
            ws.username = username;
            ws.idtarget = username;
            ws._username = username;
            try {
              const att = this._getAttachment(ws);
              att.username = username;
              if (!Array.isArray(att.multiUsers)) att.multiUsers = [];
              if (!att.multiUsers.includes(username)) att.multiUsers.push(username);
              this._setAttachment(ws, att);
            } catch (e) {}
            return { skip: true };
          }

          if (this._isRestoring) {
            try {
              this.safeSend(ws, ["needJoinRoom"]);
            } catch (e) {}
            return { skip: true };
          }

          let hasMultiSeat = false;
          try {
            await this._ensureCacheInitialized();
            const roomsData = this._storageCache?.roomsData || {};
            for (const rBucket of Object.values(roomsData)) {
              if (!rBucket?.seat) continue;
              for (const sd of Object.values(rBucket.seat)) {
                if (sd?.namauser === username && sd.isMulti === true) {
                  hasMultiSeat = true;
                  break;
                }
              }
              if (hasMultiSeat) break;
            }
          } catch (e) {}

          if (!hasMultiSeat) {
            await this._lightDeleteAllSeatsForUser(username);
          }

          return { skip: false };
        },
        C.USER_JOIN_LOCK_TIMEOUT
      );

      if (locked === null) {
        this.safeSend(ws, ["needJoinRoom"]);
        return;
      }
      if (locked?.skip) {
        return;
      }

      ws.username = username;
      ws.idtarget = username;
      ws.room = null;
      ws.roomname = null;
      ws._closing = false;
      ws._username = username;
      ws._room = null;

      try {
        const att = this._getAttachment(ws);
        att.username = username;
        if (!Array.isArray(att.multiUsers)) att.multiUsers = [];
        this._setAttachment(ws, att);
      } catch (e) {}

      let connections = this.userConnections?.get(username);
      if (!connections) {
        connections = new Set();
        try { this.userConnections?.set(username, connections); } catch (e) {}
      }
      if (!connections.has(ws)) try { connections.add(ws); } catch (e) {}
      if (!this.wsSet?.has(ws)) try { this.wsSet?.add(ws); } catch (e) {}

      if (isNewUser) {
        this.safeSend(ws, ["joinroomawal"]);
      } else {
        this.safeSend(ws, ["needJoinRoom"]);
      }
    } catch (e) {
      this._handleError('_handleSetId', e);
    }
  }

  async handleMessage(ws, raw) {
    try {
      if (!ws) return;

      const state = _wsCleanupState.get(ws);
      if (state && state.cleanupDone) {
        return;
      }

      if (ws._cleaning || ws._closing) {
        return;
      }

      try {
        const att = this._getAttachment(ws);
        if (att?.pendingStateSend && (Date.now() - att.pendingStateSend) >= 1000) {
          const pendingRoom = att.pendingStateRoom;
          att.pendingStateSend = null;
          att.pendingStateRoom = null;
          att.pendingStateUsername = null;
          this._setAttachment(ws, att);
          if (pendingRoom) {
            await this.sendAllStateTo(ws, pendingRoom, true);
          }
        }
      } catch (e) {}

      if (!this._restored && this._restorePromise) {
        try {
          await _withTimeout(this._restorePromise, C.CACHE_LOAD_TIMEOUT, 'msgRestore');
        } catch (e) {
          return;
        }
        if (!this._restored) {
          return;
        }
      }

      try {
        if (ws.readyState !== 1 || ws._closing || ws._cleaning || this.closing || this.isDestroyed) {
          return;
        }
      } catch (e) { return; }

      try {
        let str = typeof raw === 'string' ? raw : new TextDecoder().decode(raw);
        if (str.length > C.MAX_MESSAGE_SIZE) return;
        let data;
        try { data = JSON.parse(str); } catch (e) { return; }
        if (!Array.isArray(data) || !data.length) return;
        const [evt, ...args] = data;

        if (evt === "onDestroy") {
          await this._cleanupUserCompletely(ws);
          return;
        }

        if (evt === "chat" || evt === "updatePoint" || evt === "gift" || evt === "rollangak") {
          const room = args[0];
          if (room && !ROOMS_SET.has(room)) return;
        }
        await this._handleEventInternal(ws, [evt, ...args]);
      } catch (e) {
        this._handleError('handleMessage', e);
      }
    } catch (e) {
      this._handleError('handleMessage', e);
    }
  }

  async _handleEventInternal(ws, data) {
    try {
      if (!ws || !data || !data[0]) return;
      const [evt, ...args] = data;
      await this._ensureCacheInitialized();

      const currentUser = this._getWsUsername(ws);
      const wsRoom = this._getWsRoom(ws);

      switch (evt) {
        case "getCurrentNumber":
          this.safeSend(ws, ["currentNumber", this.currentNumber]);
          for (const room of ROOMS) {
            const st = this._getMultyState(room);
            if (st.running || st.chatList.length > 0) {
              this.safeSend(ws, ["multyStatus", st.running, st.index, st.chatList.length, room]);
              this.safeSend(ws, ["multyNumber", st.numberNext, room]);
            }
          }
          break;

        case "getChatHistory": {
          try {
            const room = args[0];

            if (!room || !ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }

            const reset = await this._checkAndResetHistory(room);

            if (reset) {
              this.safeSend(ws, ["chatHistory", room, "{}", true]);
              this.safeSend(ws, ["chatHistoryReset", room]);
              break;
            }

            const history = await this._loadHistoryChat(room);

            const javaJsonObject = {};
            for (const item of history) {
              javaJsonObject[String(item.timestamp)] = item.java;
            }

            const isEmpty = history.length === 0;

            this.safeSend(ws, [
              "chatHistory",
              room,
              JSON.stringify(javaJsonObject),
              isEmpty
            ]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal load history"]);
          }
          break;
        }

        case "setIdTarget2":
          await this._handleSetId(ws, args[0], args[1]);
          break;

        case "joinRoom":
          await this._handleJoin(ws, args[0]);
          break;

        case "startMulty": {
          try {
            const startRoom = args[0] || DEFAULT_MULTY_ROOM;
            if (!ROOMS_SET.has(startRoom)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }

            const st = this._getMultyState(startRoom);

            if (st.running) {
              this.safeSend(ws, ["multyStatus", st.running, st.index, st.chatList.length, startRoom]);
              break;
            }

            if (Array.isArray(st.chatList) && st.chatList.length > 0
              && typeof st.index === 'number' && st.index >= 0 && st.index < st.chatList.length) {

              st.running = true;
              this._saveMultyRunningToTable(startRoom, true).catch(() => {});

              this.safeSend(ws, ["multyStatus", true, st.index, st.chatList.length, startRoom]);
              this.safeSend(ws, ["multyNumber", st.numberNext, startRoom]);
              this.safeSend(ws, ["multyRoom", startRoom]);

              this._startMultyLoop(startRoom);
              break;
            }

            const { chatList, numberNext, index } = await this._loadMultyFromTable(startRoom);
            if (!Array.isArray(chatList) || chatList.length === 0) {
              this.safeSend(ws, ["error", `Multy chat kosong untuk room ${startRoom}`]);
              break;
            }

            st.chatList = chatList;
            st.numberNext = numberNext;
            st.index = (typeof index === 'number' && index >= 0 && index < chatList.length)
              ? index
              : 0;
            st.running = true;

            this._saveMultyRunningToTable(startRoom, true).catch(() => {});

            this.safeSend(ws, ["multyStatus", true, st.index, chatList.length, startRoom]);
            this.safeSend(ws, ["multyNumber", st.numberNext, startRoom]);
            this.safeSend(ws, ["multyRoom", startRoom]);

            this._startMultyLoop(startRoom);
          } catch (e) {
            this._handleError('startMulty', e);
          }
          break;
        }

        case "stopMulty": {
          try {
            const stopRoom = args[0] || DEFAULT_MULTY_ROOM;
            if (!ROOMS_SET.has(stopRoom)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }

            const st = this._getMultyState(stopRoom);
            st.running = false;
            this._stopMultyLoop(stopRoom);

            this._saveMultyRunningToTable(stopRoom, false).catch(() => {});
            this._saveMultyIndexToTable(stopRoom, st.index).catch(() => {});

            this.broadcast(stopRoom, ["multyStop", stopRoom]);
            this.safeSend(ws, ["multyStatus", false, st.index, st.chatList.length, stopRoom]);
          } catch (e) {
            this._handleError('stopMulty', e);
          }
          break;
        }

        case "getMultyStatus": {
          const statusRoom = args[0] || DEFAULT_MULTY_ROOM;
          if (!ROOMS_SET.has(statusRoom)) {
            this.safeSend(ws, ["error", "Invalid room"]);
            break;
          }
          const st = this._getMultyState(statusRoom);
          this.safeSend(ws, ["multyStatus", st.running, st.index, st.chatList.length, statusRoom]);
          this.safeSend(ws, ["multyNumber", st.numberNext, statusRoom]);
          this.safeSend(ws, ["multyRoom", statusRoom]);
          break;
        }

        case "getAllMultyStatus": {
          const list = [];
          for (const room of ROOMS) {
            const st = this._getMultyState(room);
            list.push([room, st.running, st.index, st.chatList.length, st.numberNext]);
          }
          this.safeSend(ws, ["allMultyStatus", list]);
          break;
        }

        case "getMultyChatData": {
          try {
            const room = args[0] || DEFAULT_MULTY_ROOM;
            if (!ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }
            const { chatList } = await this._loadMultyFromTable(room);
            const jsonStr = JSON.stringify(chatList, null, 2);
            this.safeSend(ws, ["multyChatData", jsonStr, chatList.length, room]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal load JSON"]);
          }
          break;
        }

        case "replaceMultyChat": {
          try {
            const room = args[0] || DEFAULT_MULTY_ROOM;
            const newArr = args[1];
            if (!ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }
            if (!Array.isArray(newArr)) {
              this.safeSend(ws, ["error", "Data bukan array"]);
              break;
            }

            const valid = [];
            for (const item of newArr) {
              if (!item || typeof item !== 'object') continue;
              if (!item.sender || !item.text) continue;
              valid.push({
                noimg: item.noimg ?? 10000,
                sender: String(item.sender),
                text: String(item.text),
                color: (item.color !== undefined && item.color !== null && item.color !== "")
                  ? String(item.color) : DEFAULT_MULTY_COLOR,
                textColor: (item.textColor !== undefined && item.textColor !== null && item.textColor !== "")
                  ? String(item.textColor) : DEFAULT_MULTY_TEXT_COLOR
              });
            }

            if (valid.length === 0) {
              this.safeSend(ws, ["error", "Tidak ada chat valid"]);
              break;
            }

            const ok = await this._saveMultyChatToTable(room, valid);
            if (!ok) {
              this.safeSend(ws, ["error", "Gagal simpan JSON"]);
              break;
            }

            const st = this._getMultyState(room);
            st.chatList = valid;
            st.index = 0;
            this._saveMultyIndexToTable(room, 0).catch(() => {});

            this.safeSend(ws, ["multyChatReloaded", valid.length, room]);
            this.broadcast(room, ["multyDataUpdated", room, valid.length, st.numberNext]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal simpan JSON"]);
          }
          break;
        }

        case "getMultyNumberData": {
          try {
            const room = args[0] || DEFAULT_MULTY_ROOM;
            if (!ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }
            const { numberNext } = await this._loadMultyFromTable(room);
            this.safeSend(ws, ["multyNumberData", numberNext, room]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal load number"]);
          }
          break;
        }

        case "replaceMultyNumber": {
          try {
            const room = args[0] || DEFAULT_MULTY_ROOM;
            const newNum = parseInt(args[1], 10);
            if (!ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }
            if (isNaN(newNum) || newNum < 1 || newNum > C.MAX_MULTY_NUMBER) {
              this.safeSend(ws, ["error", "Number invalid"]);
              break;
            }

            const ok = await this._saveMultyNumberToTable(room, newNum);
            if (!ok) {
              this.safeSend(ws, ["error", "Gagal simpan number"]);
              break;
            }

            const st = this._getMultyState(room);
            st.numberNext = newNum;

            this.safeSend(ws, ["multyNumberSaved", newNum, room]);
            this.broadcast(room, ["multyNumber", newNum, room]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal simpan number"]);
          }
          break;
        }

        case "replaceMultyData": {
          try {
            const room = args[0] || DEFAULT_MULTY_ROOM;
            const newArr = args[1];
            const newNum = (args[2] !== undefined && args[2] !== null) ? parseInt(args[2], 10) : null;

            if (!ROOMS_SET.has(room)) {
              this.safeSend(ws, ["error", "Invalid room"]);
              break;
            }

            const results = { chat: null, number: null };

            if (Array.isArray(newArr)) {
              const valid = [];
              for (const item of newArr) {
                if (!item || typeof item !== 'object') continue;
                if (!item.sender || !item.text) continue;
                valid.push({
                  noimg: item.noimg ?? 10000,
                  sender: String(item.sender),
                  text: String(item.text),
                  color: (item.color !== undefined && item.color !== null && item.color !== "")
                    ? String(item.color) : DEFAULT_MULTY_COLOR,
                  textColor: (item.textColor !== undefined && item.textColor !== null && item.textColor !== "")
                    ? String(item.textColor) : DEFAULT_MULTY_TEXT_COLOR
                });
              }

              if (valid.length > 0) {
                const ok = await this._saveMultyChatToTable(room, valid);
                if (ok) {
                  const st = this._getMultyState(room);
                  st.chatList = valid;
                  st.index = 0;
                  this._saveMultyIndexToTable(room, 0).catch(() => {});
                  results.chat = valid.length;
                }
              }
            }

            if (newNum !== null && !isNaN(newNum) && newNum >= 1 && newNum <= C.MAX_MULTY_NUMBER) {
              const ok = await this._saveMultyNumberToTable(room, newNum);
              if (ok) {
                const st = this._getMultyState(room);
                st.numberNext = newNum;
                results.number = newNum;
              }
            }

            this.safeSend(ws, ["multyDataSaved", room, results]);
            this.broadcast(room, ["multyDataUpdated", room, results.chat || 0, results.number || 0]);
          } catch (e) {
            this.safeSend(ws, ["error", "Gagal simpan data"]);
          }
          break;
        }

        case "multiJoin": {
          const multiUsername = args[0];
          const multiRoomname = args[1];
          if (!multiUsername || !multiRoomname) break;
          const result = await this._handleMultiJoin(ws, multiUsername, multiRoomname);
          if (!result) break;
          const { room, seat } = result;
          let connections = this.userConnections?.get(multiUsername);
          if (!connections) connections = new Set();
          if (!connections.has(ws)) try { connections.add(ws); } catch (e) {}
          try { this.userConnections?.set(multiUsername, connections); } catch (e) {}

          this._addMultiUserToAttachment(ws, multiUsername);
          try {
            const att2 = this._getAttachment(ws);
            att2.username = multiUsername;
            att2.seatInfo = { room: room, seat: seat };
            this._setAttachment(ws, att2);
          } catch (e) {}

          ws._username = multiUsername;
          ws._room = room;
          ws._joinedAt = Date.now();
          try { this.wsActiveMulti?.set(ws, { username: multiUsername, room: room }); } catch (e) {}
          for (const [otherRoom, clients] of (this.roomClients || new Map())) {
            if (otherRoom !== room && clients) {
              try { clients.delete(ws); } catch (e) {}
            }
          }
          const roomClients = this.roomClients?.get(room);
          if (roomClients && !roomClients.has(ws)) try { roomClients.add(ws); } catch (e) {}
          this.safeSend(ws, ["rooMasukMulti", seat, room]);
          await this.updateRoomCount(room);
          break;
        }

        case "multiJoin2": {
          const multiUsername2 = args[0];
          const multiRoomname2 = args[1];
          if (!multiUsername2 || !multiRoomname2) break;

          const result2 = await this._handleMultiJoin2(ws, multiUsername2, multiRoomname2);
          if (!result2) break;

          const { room, seat } = result2;

          ws._username = multiUsername2;
          ws._room = room;
          ws.username = multiUsername2;
          ws.room = room;
          ws.roomname = room;
          ws.idtarget = multiUsername2;
          ws._joinedAt = Date.now();

          let connections = this.userConnections?.get(multiUsername2);
          if (!connections) connections = new Set();
          if (!connections.has(ws)) try { connections.add(ws); } catch (e) {}
          try { this.userConnections?.set(multiUsername2, connections); } catch (e) {}

          this._addMultiUserToAttachment(ws, multiUsername2);
          try {
            const att2 = this._getAttachment(ws);
            att2.username = multiUsername2;
            att2.seatInfo = { room: room, seat: seat };
            this._setAttachment(ws, att2);
          } catch (e) {}

          for (const [otherRoom, clients] of (this.roomClients || new Map())) {
            if (otherRoom !== room && clients) {
              try { clients.delete(ws); } catch (e) {}
            }
          }
          const roomClients = this.roomClients?.get(room);
          if (roomClients && !roomClients.has(ws)) try { roomClients.add(ws); } catch (e) {}

          if (!this.wsSet?.has(ws)) try { this.wsSet?.add(ws); } catch (e) {}

          this.safeSend(ws, ["rooMasukMulti2", seat, room]);
          await this.updateRoomCount(room);
          break;
        }

        case "exitMulti": {
          const targetUsername = args[0];
          if (!targetUsername) break;
          try {
            const found = await this._findUserInAnyRoom(targetUsername);
            const roomName = found?.room;
            const seatNumber = found?.seat;

            if (roomName && seatNumber) {
              await this._deleteSeatInRoom(roomName, seatNumber, true);
            }
            this._removeUserIndex(targetUsername);

            this._removeMultiUserFromAttachment(ws, targetUsername);

            const att2 = this._getAttachment(ws);
            if (att2.username === targetUsername) {
              const remaining = Array.isArray(att2.multiUsers) ? att2.multiUsers : [];
              const next = remaining[0] || null;
              att2.username = next;
              if (next) {
                const nf = await this._findUserInAnyRoom(next);
                if (nf) {
                  ws.username = next;
                  ws._username = next;
                  ws.room = nf.room;
                  ws._room = nf.room;
                  ws.roomname = nf.room;
                  ws.idtarget = next;
                  att2.seatInfo = { room: nf.room, seat: nf.seat };
                  this.wsActiveMulti.set(ws, { username: next, room: nf.room });
                }
              } else {
                this.wsActiveMulti.delete(ws);
                ws.username = null;
                ws._username = null;
                att2.seatInfo = null;
              }
            }
            this._setAttachment(ws, att2);
          } catch (e) {}
          break;
        }

        case "exitMulti2": {
          const targetUsername2 = args[0];
          if (!targetUsername2) break;
          try {
            const found = await this._findUserInAnyRoom(targetUsername2);
            const roomName = found?.room;
            const seatNumber = found?.seat;

            if (roomName && seatNumber) {
              await this._deleteSeatInRoom(roomName, seatNumber, true);
            }
            this._removeUserIndex(targetUsername2);

            this._removeMultiUserFromAttachment(ws, targetUsername2);

            const att2 = this._getAttachment(ws);
            if (att2.username === targetUsername2) {
              const remaining = Array.isArray(att2.multiUsers) ? att2.multiUsers : [];
              const next = remaining[0] || null;
              att2.username = next;
              if (next) {
                const nf = await this._findUserInAnyRoom(next);
                if (nf) {
                  ws.username = next;
                  ws._username = next;
                  ws.room = nf.room;
                  ws._room = nf.room;
                  ws.roomname = nf.room;
                  ws.idtarget = next;
                  att2.seatInfo = { room: nf.room, seat: nf.seat };
                  this.wsActiveMulti.set(ws, { username: next, room: nf.room });
                }
              } else {
                this.wsActiveMulti.delete(ws);
                ws.username = null;
                ws._username = null;
                att2.seatInfo = null;
              }
            }
            this._setAttachment(ws, att2);
          } catch (e) {}
          break;
        }

        case "setActiveMulti": {
          const targetUsername = args[0];
          if (!targetUsername) break;

          try {
            const allSeats = await this._findAllSeatsForUser(targetUsername);
            const found =
              allSeats.find(s => s.isMulti === true) ||
              allSeats[0] ||
              null;

            if (!found) {
              this.safeSend(ws, ["error", "User tidak punya kursi untuk diaktifkan"]);
              break;
            }

            const roomName = found.room;
            const seatNumber = found.seat;

            try {
              this.wsActiveMulti?.set(ws, { username: targetUsername, room: roomName });
            } catch (e) {}

            for (const [otherRoom, clients] of (this.roomClients || new Map())) {
              if (otherRoom !== roomName && clients) {
                try { clients.delete(ws); } catch (e) {}
              }
            }
            const roomClients = this.roomClients?.get(roomName);
            if (roomClients && !roomClients.has(ws)) {
              try { roomClients.add(ws); } catch (e) {}
            }

            ws.username = targetUsername;
            ws.idtarget = targetUsername;
            ws.room = roomName;
            ws.roomname = roomName;
            ws._username = targetUsername;
            ws._room = roomName;

            this._addMultiUserToAttachment(ws, targetUsername);
            try {
              const att2 = this._getAttachment(ws);
              att2.username = targetUsername;
              att2.seatInfo = { room: roomName, seat: seatNumber };
              this._setAttachment(ws, att2);
            } catch (e) {}

            let connections = this.userConnections?.get(targetUsername);
            if (!connections) {
              connections = new Set();
              try { this.userConnections?.set(targetUsername, connections); } catch (e) {}
            }
            if (!connections.has(ws)) try { connections.add(ws); } catch (e) {}
            if (!this.wsSet?.has(ws)) try { this.wsSet?.add(ws); } catch (e) {}

            this.safeSend(ws, ["activeChangedMulti", targetUsername, seatNumber, roomName]);
            this.broadcast(roomName, ["userActiveChanged", targetUsername, seatNumber]);

          } catch (e) {
            this.safeSend(ws, ["error", "Gagal mengaktifkan multi"]);
          }
          break;
        }

        case "updateKursi": {
          const [kursiRoom, kursiSeat, kursiNoimg, kursiName, kursiColor, kursiBawah, kursiAtas, kursiVip, kursiVt] = args;

          if (!kursiRoom || !ROOMS_SET.has(kursiRoom)) break;
          if (typeof kursiSeat !== 'number' || kursiSeat < 1 || kursiSeat > C.MAX_SEATS) break;

          const activeUser = currentUser || kursiName || "";

          let isMultiVal = false;
          try {
            if (this.wsActiveMulti?.has(ws)) {
              isMultiVal = true;
            } else {
              const existingSeat = this._storageCache?.roomsData?.[kursiRoom]?.seat?.[kursiSeat];
              if (existingSeat?.isMulti === true) isMultiVal = true;
            }
          } catch (e) {}

          try {
            await this._withLock(
              this._kursiLocks,
              `kursi_${kursiRoom}_${kursiSeat}`,
              async () => {
                const updateData = {
                  namauser: activeUser,
                  isMulti: isMultiVal,
                  noimageUrl: kursiNoimg,
                  color: kursiColor,
                  itembawah: kursiBawah,
                  itematas: kursiAtas,
                  vip: kursiVip,
                  viptanda: kursiVt
                };

                const result = await this._updateKursi(kursiRoom, kursiSeat, updateData);

                if (result && result.success) {
                  this.broadcast(kursiRoom, [
                    "kursiBatchUpdate",
                    kursiRoom,
                    [[kursiSeat, result.data]]
                  ]);
                }

                return result;
              },
              C.LOCK_TIMEOUT
            );
          } catch (e) {}
          break;
        }

        case "chat": {
          const [chatRoom, chatNoimg, chatUser, rawChatMsg, chatColor, chatTextColor] = args;
          const chatMsg = _normalizeChatWhitespace(rawChatMsg);
          if (!chatMsg || !ROOMS_SET.has(chatRoom)) break;
          const found = await this._findUserInAnyRoom(chatUser);
          if (!found || found.room !== chatRoom) break;
          if (wsRoom !== chatRoom) break;

          if (found.isMulti === true) {
            await this._setUserColorCache(chatUser, chatColor, chatTextColor);
          }

          const chatData = ["chat", chatRoom, chatNoimg, chatUser, chatMsg, chatColor, chatTextColor];

          this.broadcast(chatRoom, chatData);
          this._saveHistoryChat(chatRoom, chatData).catch(() => {});

          break;
        }

        case "updatePoint": {
          const [pointRoom, pointSeat, pointX, pointY, pointFast] = args;

          if (!pointRoom || typeof pointSeat !== 'number') break;
          if (!ROOMS_SET.has(pointRoom)) break;

          if (!currentUser) break;

          const updated = await this._updatePointDirect(
            pointRoom, pointSeat, pointX, pointY, pointFast === 1
          );

          if (updated) {
            this.broadcast(pointRoom, [
              "pointUpdated", pointRoom, pointSeat, pointX, pointY, pointFast
            ]);
          }
          break;
        }

        case "gift": {
          const [giftRoom, giftSender, giftReceiver, giftGiftName] = args;
          if (giftRoom && ROOMS_SET.has(giftRoom)) {
            const roomBucket = await this._getRoomBucket(giftRoom);
            let senderFound = false;
            let receiverFound = false;
            for (const [, data] of Object.entries(roomBucket.seat || {})) {
              if (data?.namauser === giftSender) senderFound = true;
              if (data?.namauser === giftReceiver) receiverFound = true;
              if (senderFound && receiverFound) break;
            }
            if (!senderFound || !receiverFound) break;
            if (wsRoom !== giftRoom) break;
            this.broadcast(giftRoom, ["gift", giftRoom, giftSender, giftReceiver, giftGiftName, Date.now()]);
          }
          break;
        }

        case "rollangak": {
          const [rollRoom, rollUser, rollAngka] = args;
          if (rollRoom && ROOMS_SET.has(rollRoom)) {
            const found = await this._findUserInAnyRoom(rollUser);
            if (!found || found.room !== rollRoom) break;
            if (wsRoom !== rollRoom) break;
            this.broadcast(rollRoom, ["rollangakBroadcast", rollRoom, rollUser, rollAngka]);
          }
          break;
        }

        case "removeKursiAndPoint": {
          const [removeRoom, removeSeat] = args;
          if (!currentUser) break;
          const found = await this._findUserInAnyRoom(currentUser);
          if (!found || found.room !== removeRoom) break;
          const roomBucket = await this._getRoomData(removeRoom);
          let username = null;
          if (roomBucket?.seat?.[removeSeat]) {
            username = roomBucket.seat[removeSeat].namauser;
          }
          if (username) {
            await this._removeUserFromRoom(username, removeRoom);
          }
          break;
        }

        case "setMuteType": {
          const [muteVal, muteRoom] = args;
          if (!muteRoom || !ROOMS_SET.has(muteRoom)) break;
          if (!currentUser) break;
          const found = await this._findUserInAnyRoom(currentUser);
          if (!found || found.room !== muteRoom) break;
          await this._updateMuteInRoom(muteRoom, !!muteVal);
          this.broadcast(muteRoom, ["muteStatusChanged", !!muteVal, muteRoom]);
          break;
        }

        case "private": {
          const [privTarget, privNoimg, rawPrivMsg, privSender] = args;
          const privMsg = _normalizeChatWhitespace(rawPrivMsg);
          if (privTarget && privMsg) {
            const targetConns = this.userConnections?.get(privTarget);
            if (targetConns) {
              for (const targetWs of targetConns) {
                if (targetWs?.readyState === 1) {
                  this.safeSend(targetWs, ["private", privTarget, privNoimg, privMsg, Date.now(), privSender]);
                  break;
                }
              }
            }
            this.safeSend(ws, ["private", privTarget, privNoimg, privMsg, Date.now(), privSender]);
          }
          break;
        }

        case "sendnotif": {
          try {
            const [notifTarget, notifNoimg, notifUser, notifMsg] = args;
            if (notifTarget && notifMsg) {
              const targetConns = this.userConnections?.get(notifTarget);
              if (targetConns) {
                for (const c of targetConns) {
                  if (c?.readyState === 1) {
                    this.safeSend(c, ["notif", notifNoimg, notifUser, notifMsg, Date.now()]);
                    break;
                  }
                }
              }
            }
          } catch (e) {}
          break;
        }

        case "isUserOnline": {
          const [onlineTarget, onlineCallback] = args;
          let isOnline = false;
          const found = await this._findUserInAnyRoom(onlineTarget);
          if (found) {
            if (found.isMulti === true) {
              isOnline = true;
            } else {
              const connections = this.userConnections?.get(onlineTarget);
              if (connections) {
                for (const conn of connections) {
                  if (conn?.readyState === 1) {
                    isOnline = true;
                    break;
                  }
                }
              }
            }
          }
          this.safeSend(ws, ["userOnlineStatus", onlineTarget, isOnline, onlineCallback || ""]);
          break;
        }

        case "getOnlineUsers": {
          const now = Date.now();
          const users = [];
          const seen = new Set();
          await this._ensureCacheInitialized();
          const roomsData = this._storageCache?.roomsData || {};

          const userMap = new Map();
          for (const [, roomBucket] of Object.entries(roomsData)) {
            if (!roomBucket?.seat) continue;
            for (const [, data] of Object.entries(roomBucket.seat)) {
              const username = data?.namauser;
              if (!username || String(username).trim() === '') continue;

              const prev = userMap.get(username);
              if (!prev || (data.isMulti === true && prev.isMulti !== true)) {
                userMap.set(username, { isMulti: data.isMulti === true });
              }
            }
          }

          for (const [username, info] of userMap) {
            if (seen.has(username)) continue;

            let isOnline = false;
            if (info.isMulti === true) {
              isOnline = true;
            } else {
              const connections = this.userConnections?.get(username);
              if (connections) {
                for (const conn of connections) {
                  if (conn?.readyState === 1) {
                    isOnline = true;
                    break;
                  }
                }
              }
            }

            if (isOnline) {
              users.push(username);
              seen.add(username);
            }
          }

          this._onlineUsersCache = users;
          this._onlineUsersCacheTime = now;

          this.safeSend(ws, ["allOnlineUsers", users]);
          break;
        }

        case "getAllRoomsUserCount": {
          await this._ensureCacheInitialized();
          const counts = {};
          for (const room of ROOMS) {
            const roomBucket = this._storageCache?.roomsData?.[room];
            let count = 0;
            if (roomBucket?.seat) {
              for (const seat in roomBucket.seat) {
                const uname = roomBucket.seat[seat]?.namauser;
                if (uname && String(uname).trim() !== '') count++;
              }
            }
            counts[room] = count;
          }

          const entries = Object.entries(counts);
          this._roomCountsCache = entries;
          this._roomCountsCacheTime = Date.now();

          this.safeSend(ws, ["allRoomsUserCount", entries]);
          break;
        }

        case "getRoomUserCount": {
          const roomName = args[0];
          if (roomName && ROOMS_SET.has(roomName)) {
            const count = await this._getRoomCount(roomName);
            this.safeSend(ws, ["roomUserCount", roomName, count]);
          }
          break;
        }

        case "getMuteType": {
          const getMuteRoom = args[0];
          if (getMuteRoom && ROOMS_SET.has(getMuteRoom)) {
            await this._ensureCacheInitialized();
            const roomBucket = this._storageCache?.roomsData?.[getMuteRoom];
            this.safeSend(ws, ["muteTypeResponse", roomBucket?.mute || false, getMuteRoom]);
          }
          break;
        }

        case "isInRoom": {
          let isInRoom = false;
          if (currentUser) {
            const found = await this._findUserInAnyRoom(currentUser);
            if (found) {
              isInRoom = true;
            }
          }
          this.safeSend(ws, ["inRoomStatus", isInRoom]);
          break;
        }

        case "resetRoom": {
          const resetRoomName = args[0];
          if (resetRoomName && ROOMS_SET.has(resetRoomName)) {
            await this._ensureCacheInitialized();
            const roomBucket = this._storageCache?.roomsData?.[resetRoomName];
            if (roomBucket) {
              const removedMultiUsernames = [];
              for (const seatStr in roomBucket.seat) {
                const seatData = roomBucket.seat[seatStr];
                const uname = seatData?.namauser;
                const isMulti = seatData?.isMulti === true;
                if (uname) {
                  this._removeUserIndex(uname);
                  if (isMulti) removedMultiUsernames.push(uname);
                }
              }
              roomBucket.seat = {};
              roomBucket.point = {};
              roomBucket.mute = false;

              if (removedMultiUsernames.length > 0) {
                for (const u of removedMultiUsernames) {
                  this._userNoimgCache.delete(u);
                  this._userColorCache.delete(u);
                }
                this._scheduleSaveNoimgCache();
                this._scheduleSaveColorCache();
              }

              if (this.db) {
                try {
                  await _withTimeout(
                    this.db
                      .prepare(`DELETE FROM ${TABLE_NAME} WHERE key LIKE ? OR key LIKE ? OR key = ?`)
                      .bind(`seat_${resetRoomName}_%`, `point_${resetRoomName}_%`, `mute_${resetRoomName}`)
                      .run(),
                    C.D1_DELETE_TIMEOUT_MS, 'resetRoom'
                  );
                } catch (e) {}
              }
              this.broadcast(resetRoomName, ["resetRoom", resetRoomName]);
              await this.updateRoomCount(resetRoomName);
            }
          }
          break;
        }

        case "modwarning": {
          const modRoom = args[0];
          if (modRoom && ROOMS_SET.has(modRoom)) {
            if (!currentUser) break;
            const found = await this._findUserInAnyRoom(currentUser);
            if (!found || found.room !== modRoom) break;
            this.broadcast(modRoom, ["modwarning", modRoom]);
          }
          break;
        }

        default:
          break;
      }
    } catch (e) {
      this._handleError('_handleEventInternal', e);
    }
  }

  async fetch(req) {
    try {
      if (!this._restored && !this._restorePromise) {
        this._restorePromise = this._restoreWithRetry();
      }

      if (this.closing || this.isDestroyed) {
        return new Response("Shutting down", { status: 503 });
      }

      const upgrade = req.headers.get("Upgrade");
      const isWsUpgrade = upgrade === "websocket";

      if (this._circuitOpen) {
        const now = Date.now();
        if (now - this._lastResetTime > C.ERROR_RESET_INTERVAL_MS) {
          this._circuitOpen = false;
          this._errorCount = 0;
          this._requestCount = 0;
          this._lastResetTime = now;
          this._lastRequestDecay = now;
        } else if (!isWsUpgrade) {
          return new Response("Service temporarily unavailable", {
            status: 503,
            headers: { 'Retry-After': '10', 'Content-Type': 'text/plain' }
          });
        } else {
          this._circuitOpen = false;
          this._errorCount = 0;
        }
      }

      const now = Date.now();
      const elapsed = now - this._lastRequestDecay;
      if (elapsed > 1000) {
        const elapsedSeconds = Math.floor(elapsed / 1000);
        this._requestCount = Math.max(0, this._requestCount - elapsedSeconds * 5);
        this._lastRequestDecay = now;
      }

      this._requestCount++;
      if (!isWsUpgrade && this._requestCount > C.RATE_LIMIT_MAX) {
        return new Response("Rate limit exceeded", {
          status: 429,
          headers: { 'Retry-After': '10', 'Content-Type': 'text/plain' }
        });
      }

      if (!this._restored && this._restorePromise) {
        try {
          await _withTimeout(this._restorePromise, C.CACHE_LOAD_TIMEOUT, 'fetchRestore');
        } catch (e) {
          if (!this._cacheInitialized) {
            this._storageCache = this._storageCache || { roomsData: {}, currentNumber: 1 };
            this._cacheInitialized = true;
            this._restored = true;
            this._restoreDone = true;
            this._restoreFailed = true;
            this._isRestoring = false;
          }
        }
      }

      await this._ensureCacheInitialized();

      if (this._restored && this._pendingEvents?.length > 0) {
        this._processPendingEvents().catch(() => {});
      }

      try {
        if (!isWsUpgrade) {
          const runningRooms = this._getRunningRooms();
          const multyStatus = {};
          for (const room of ROOMS) {
            const st = this._getMultyState(room);
            multyStatus[room] = {
              running: st.running,
              index: st.index,
              total: st.chatList.length,
              numberNext: st.numberNext,
              loopActive: !!st.loopTimer,
            };
          }

          const noimgCacheObj = {};
          for (const [u, n] of this._userNoimgCache) {
            noimgCacheObj[u] = n;
          }

          const colorCacheObj = {};
          for (const [u, c] of this._userColorCache) {
            colorCacheObj[u] = c;
          }

          let totalSeats = 0;
          for (const room of ROOMS) {
            const rb = this._storageCache?.roomsData?.[room];
            if (rb?.seat) {
              totalSeats += Object.keys(rb.seat).length;
            }
          }

          let alarmActive = false;
          try {
            const alarmFn = this.ctx?.storage?.getAlarm;
            if (typeof alarmFn === 'function') {
              const val = await Promise.resolve(alarmFn.call(this.ctx.storage)).catch(() => null);
              alarmActive = !!val;
            }
          } catch (e) {}

          return new Response(JSON.stringify({
            currentNumber: this.currentNumber,
            alarmActive: alarmActive,
            intervalMin: C.NUMBER_INTERVAL_MS / 60000,
            multyRooms: multyStatus,
            runningRooms: runningRooms,
            multyRestored: this._multyRestored,
            defaultMultyColor: DEFAULT_MULTY_COLOR,
            defaultMultyTextColor: DEFAULT_MULTY_TEXT_COLOR,
            noimgCacheSize: this._userNoimgCache?.size || 0,
            noimgCache: noimgCacheObj,
            colorCacheSize: this._userColorCache?.size || 0,
            colorCache: colorCacheObj,
            historyTables: Array.from(this._historyTableReady),
            totalSeatsInCache: totalSeats,
            cacheInitialized: this._cacheInitialized,
            restoreFailed: this._restoreFailed,
            joinCooldownSize: this._joinCooldown?.size || 0,
            wsSetSize: this.wsSet?.size || 0,
            uptimeMs: Date.now() - this._startTime,
          }), {
            status: 200,
            headers: { "Content-Type": "application/json", "Cache-Control": "no-cache" }
          });
        }

        if ((this.wsSet?.size || 0) >= C.MAX_GLOBAL_CONNECTIONS) {
          return new Response("Server full", { status: 503 });
        }

        const pair = new WebSocketPair();
        const [client, server] = [pair[0], pair[1]];
        try { this.ctx?.acceptWebSocket(server); }
        catch (e) { return new Response("WebSocket acceptance failed", { status: 500 }); }

        server.username = null;
        server.room = null;
        server.roomname = null;
        server.idtarget = null;
        server._closing = false;
        server._cleaning = false;
        server._username = null;
        server._room = null;
        server._wsId = Date.now() + Math.random();
        server._createdAt = Date.now();
        server._msgQueueLen = 0;
        try { server.serializeAttachment({ multiUsers: [] }); } catch (e) {}

        try {
          _wsCleanupState.set(server, { cleanupDone: false, cleaning: false });
        } catch (e) {}

        if (!this.wsSet?.has(server)) try { this.wsSet?.add(server); } catch (e) {}

        return new Response(null, { status: 101, webSocket: client });
      } catch (e) {
        if (e?.overloaded || e?.retryable) {
          return new Response("Overloaded", {
            status: 503,
            headers: { 'Retry-After': '2', 'Content-Type': 'text/plain' }
          });
        }
        this._handleError('fetch', e);
        return new Response("Internal Server Error", { status: 500 });
      }
    } catch (e) {
      if (e?.overloaded || e?.retryable) {
        return new Response("Overloaded", {
          status: 503,
          headers: { 'Retry-After': '2', 'Content-Type': 'text/plain' }
        });
      }
      this._handleError('fetch', e);
      return new Response("Internal Server Error", { status: 500 });
    }
  }

  _handleError(type, error) {
    try {
      if (error?.overloaded || error?.retryable) {
        return;
      }

      const now = Date.now();
      if (now - this._lastErrorReset > C.ERROR_RESET_INTERVAL_MS) {
        this._errorCount = 0;
        this._lastErrorReset = now;
      }
      this._errorCount++;
      const maxErr = C.MAX_ERROR_COUNT || 60;
      if (this._errorCount > maxErr) {
        this._circuitOpen = true;
        this._lastResetTime = now;
      }
    } catch (e) {}
  }

  // FIX [L1]: bersihkan semua timer aktif saat destroy
  async destroy() {
    if (this.isDestroyed) return;
    this.isDestroyed = true;
    this.closing = true;

    this._stopAllMultyLoops();
    await this._flushPendingPointSaves();
    this._clearAllTimers();

    const wsCopy = Array.from(this.wsSet || new Set());
    for (const ws of wsCopy) {
      if (!ws) continue;
      const isMulti = this.wsActiveMulti?.has(ws) || false;
      try { if (ws.readyState === 1) ws.close(1000, "Shutdown"); } catch (e) {}
      if (isMulti) {
        try { this.wsSet?.delete(ws); } catch (e) {}
        try { this.wsActiveMulti?.delete(ws); } catch (e) {}
        const room = this._getWsRoom(ws);
        if (room) {
          const rc = this.roomClients?.get(room);
          if (rc) try { rc.delete(ws); } catch (e) {}
        }
      }
    }

    if (this.userConnections) {
      for (const [username, conns] of this.userConnections) {
        try { conns.clear(); } catch (e) {}
        try { this.userConnections.delete(username); } catch (e) {}
      }
    }
    if (this.roomClients) {
      for (const [, clients] of this.roomClients) {
        try { clients.clear(); } catch (e) {}
      }
    }
    try { this.wsSet?.clear(); } catch (e) {}
    try { this.wsActiveMulti?.clear(); } catch (e) {}
    this._storageCache = { roomsData: {}, currentNumber: 1 };
    this._onlineUsersCache = null;
    this._onlineUsersCacheTime = 0;
    this._roomCountsCache = null;
    this._roomCountsCacheTime = 0;
    this._restoreRemovedSeats = [];
    this._hasBroadcastRemoveKursi = new Set();
    this._userIndex = new Map();
    this._userNoimgCache = new Map();
    this._userColorCache = new Map();

    this._multyState = new Map();
    this._multyRestored = false;
    this._historyTableReady = new Set();
    this._historyTableFailed = new Set();

    this._globalLocks = new Map();
    this._roomLocks = new Map();
    this._roomWriteLocks = new Map();
    this._userJoinLock = new Map();
    this._kursiLocks = new Map();
    this._joinCooldown = new Map();
    this._pendingEvents = [];
    this._eventQueue = [];
  }
}

export default ChatServer;
