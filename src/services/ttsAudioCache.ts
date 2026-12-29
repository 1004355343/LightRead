/**
 * 在线语音 (Edge) 的本地朗读缓存 (IndexedDB, 库 lightread-tts-audio).
 * 「提前缓存 N 章」(services/listenAhead.ts) 与正常听书合成的 mp3 都存在这里:
 * 之后播放同一块 (音色、语速、文本都相同) 直接读缓存, 不联网。
 * 缓存只是加速: 丢了会重新合成; 打不开 IndexedDB (隐私模式 / 配额) 时当作没有缓存。
 */
const DB_NAME = 'lightread-tts-audio'
const DB_VERSION = 1
const STORE_AUDIO = 'audio'
/** 缓存上限: 超过后按写入时间从旧到新删, 留到 80% 以下 */
const MAX_BYTES = 300 * 1024 * 1024

interface AudioRec {
  key: string
  buf: ArrayBuffer
  size: number
  /** 写入时间 (清理时先删旧的) */
  at: number
}

let dbPromise: Promise<IDBDatabase | null> | null = null
let approxBytes = 0
let bytesLoaded = false
let pruning = false

function openDb(): Promise<IDBDatabase | null> {
  if (dbPromise) return dbPromise
  dbPromise = new Promise(resolve => {
    if (typeof indexedDB === 'undefined') { resolve(null); return }
    try {
      const req = indexedDB.open(DB_NAME, DB_VERSION)
      req.onupgradeneeded = () => {
        const db = req.result
        if (!db.objectStoreNames.contains(STORE_AUDIO)) {
          const store = db.createObjectStore(STORE_AUDIO, { keyPath: 'key' })
          store.createIndex('at', 'at')
        }
      }
      req.onsuccess = () => resolve(req.result)
      req.onerror = () => resolve(null)
      req.onblocked = () => resolve(null)
    } catch {
      resolve(null)
    }
  })
  return dbPromise
}

/** 缓存键: 音色 + 语速百分比 + 文本 (文本原样作键, 不用哈希, 不会撞) */
export function speechCacheKey(voice: string, ratePercent: number, text: string): string {
  return `${voice}|${ratePercent}|${text}`
}

function reqResult<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result)
    req.onerror = () => reject(req.error)
  })
}

function txDone(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve()
    tx.onerror = () => reject(tx.error)
    tx.onabort = () => reject(tx.error)
  })
}

/** 扫描一遍缓存的实际占用 */
function scanBytes(db: IDBDatabase): Promise<number> {
  return new Promise(resolve => {
    try {
      const req = db.transaction(STORE_AUDIO, 'readonly').objectStore(STORE_AUDIO).openCursor()
      let sum = 0
      req.onsuccess = () => {
        const cursor = req.result
        if (!cursor) { resolve(sum); return }
        sum += (cursor.value as AudioRec).size || 0
        cursor.continue()
      }
      req.onerror = () => resolve(sum)
    } catch {
      resolve(0)
    }
  })
}

/** 读缓存; 没有 (或缓存不可用) 返回 null */
export async function getCachedSpeech(key: string): Promise<Blob | null> {
  try {
    const db = await openDb()
    if (!db) return null
    const rec = await reqResult(db.transaction(STORE_AUDIO, 'readonly').objectStore(STORE_AUDIO).get(key)) as AudioRec | undefined
    return rec ? new Blob([rec.buf], { type: 'audio/mpeg' }) : null
  } catch {
    return null
  }
}

/** 写缓存 (已存在就覆盖); 失败静默, 不影响朗读 */
export async function putCachedSpeech(key: string, blob: Blob): Promise<void> {
  try {
    const db = await openDb()
    if (!db) return
    const buf = await blob.arrayBuffer()
    const rec: AudioRec = { key, buf, size: buf.byteLength, at: Date.now() }
    const tx = db.transaction(STORE_AUDIO, 'readwrite')
    tx.objectStore(STORE_AUDIO).put(rec)
    await txDone(tx)
    if (!bytesLoaded) {
      approxBytes = await scanBytes(db)
      bytesLoaded = true
    } else {
      approxBytes += rec.size
    }
    if (approxBytes > MAX_BYTES) void prune(db).catch(() => {})
  } catch {
    /* 缓存只是加速, 写不进去也不影响朗读 */
  }
}

/** 超出上限: 按写入时间从旧到新删到 80% 以下 */
async function prune(db: IDBDatabase): Promise<void> {
  if (pruning) return
  pruning = true
  try {
    const total = await scanBytes(db)
    let over = total - Math.floor(MAX_BYTES * 0.8)
    if (over > 0) {
      await new Promise<void>(resolve => {
        const tx = db.transaction(STORE_AUDIO, 'readwrite')
        const req = tx.objectStore(STORE_AUDIO).index('at').openCursor()
        req.onsuccess = () => {
          const cursor = req.result
          if (!cursor || over <= 0) return
          over -= (cursor.value as AudioRec).size || 0
          cursor.delete()
          cursor.continue()
        }
        tx.oncomplete = () => resolve()
        tx.onerror = () => resolve()
        tx.onabort = () => resolve()
      })
    }
    approxBytes = await scanBytes(db)
  } finally {
    pruning = false
  }
}
