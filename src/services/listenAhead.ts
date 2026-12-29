/**
 * 「提前缓存 N 章」(2026-12-29 用户要求): 不听的时候把当前位置往后的 N 章合成好, 存进在线语音的本地缓存。
 * 分块与 ListenPlayer 从同一位置起播时完全相同 (同一个 ListenFeed 起点、同一份 ChunkProfile),
 * 之后从同一位置开始听, 每一块都直接命中缓存 (services/ttsAudioCache.ts)。
 * 「章」按分节 (book.sections) 计: 每节读完 (sectionEnd) 算一章。
 */
import { ChunkPrefetcher, SentenceSource, sleep } from './audioQueue.ts'
import { CHUNK_PROFILES, chunkWeight, estimateSeconds, type ChunkProfile, type ListenChunk } from './listenPlan.ts'
import type { ListenFeed } from './listenPlayer.ts'

export interface ChapterAheadOptions {
  /** 从与播放相同的位置开始 (listenStartPoint('auto') -> makeFeed) */
  feed: ListenFeed
  /** 要缓存的章数 (分节数) */
  chapters: number
  /** 语速 (与播放一致; 分块大小与缓存键都依赖它) */
  rate: number
  /** 分块规则, 默认在线语音 */
  profile?: ChunkProfile
  /** 同时合成的块数 */
  concurrency?: number
  /** 合成一块并写进缓存 */
  warm: (text: string) => Promise<unknown>
}

/** 句子的定位键是 "分节:段:句", 取分节号 */
function sectionOf(key: string): number {
  const i = key.indexOf(':')
  const n = i < 0 ? Number(key) : Number(key.slice(0, i))
  return Number.isFinite(n) ? n : -1
}

/**
 * 不设时长上限 (只靠章数收尾): ChunkPrefetcher 的 horizon() 把非有限值当 0,
 * 所以给一个足够大的有限秒数 (约 31 年), 让所有块都按章数一直合成下去。
 */
const CACHE_ALL_SECONDS = 1e9

export class ChapterAheadCache {
  private prefetcher: ChunkPrefetcher<never> | null = null
  private onChange: () => void
  private _done = 0
  private _total = 0
  private _failed = false

  /** onChange: 进度 / 状态变了 (含结束) */
  constructor(onChange: () => void) {
    this.onChange = onChange
  }

  get running(): boolean { return !!this.prefetcher }
  /** 已缓存完的章数 (停止后保留) */
  get done(): number { return this._done }
  /** 目标章数 (运行中为请求的章数, 结束后为书里实际有的章数) */
  get total(): number { return this._total }
  /** 最近一次是否因出错停止 */
  get failed(): boolean { return this._failed }

  /** 开始; 已开始或章数不合法返回 false */
  start(opts: ChapterAheadOptions): boolean {
    this.stop()
    const chapters = Math.floor(opts.chapters)
    if (!Number.isFinite(chapters) || chapters < 1) return false
    this._done = 0
    this._total = chapters
    this._failed = false
    const rate = opts.rate
    /** 已经读到 / 开始合成的分节号 (按顺序) */
    const order: number[] = []
    const seen = new Set<number>()
    // 只放行前 chapters 个分节; 读到下一节的句子就结束 (像书读完了), 分块随之收尾
    const source: ListenFeed = {
      async next() {
        const sentence = await opts.feed.next()
        if (!sentence) return null
        const index = sectionOf(sentence.key)
        if (index >= 0 && !seen.has(index)) {
          if (seen.size >= chapters) return null
          seen.add(index)
          order.push(index)
        }
        return sentence
      },
    }
    let prefetcher!: ChunkPrefetcher<never>
    const warm = async (text: string): Promise<void> => {
      try {
        await opts.warm(text)
      } catch (error) {
        if (prefetcher.isCancelled) throw error
        // 网络偶发失败: 等一下再试一次; 还不行就整体停下 (不把后面的块一块块失败下去)
        await sleep(800)
        if (prefetcher.isCancelled) throw error
        await opts.warm(text)
      }
    }
    prefetcher = new ChunkPrefetcher<never>({
      source: new SentenceSource(source),
      profile: opts.profile ?? CHUNK_PROFILES.edge,
      concurrency: opts.concurrency ?? 2,
      // 只缓存不播放: 全部块都走 warm (远处), 内存里一块也不留
      lookaheadSeconds: 0,
      maxChunks: 0,
      rate,
      synth: () => Promise.reject(new Error('cache only')),
      seconds: () => 0,
      warm: chunk => {
        if (prefetcher.isCancelled) return Promise.reject(new DOMException('aborted', 'AbortError'))
        const secs = estimateSeconds(chunkWeight(chunk), rate)
        return warm(chunk.text).then(() => {
          if (this.prefetcher === prefetcher) this.markChunk(chunk, order)
          return secs
        }, error => {
          if (!prefetcher.isCancelled) {
            this._failed = true
            prefetcher.cancel()
          }
          throw error
        })
      },
      cacheSeconds: CACHE_ALL_SECONDS,
    })
    this.prefetcher = prefetcher
    prefetcher.start()
    this.onChange()
    void this.watch(prefetcher, order)
    return true
  }

  /** 停下 (正在合成的块也放弃); 已写进缓存的保留 */
  stop(): void {
    const prefetcher = this.prefetcher
    if (!prefetcher) return
    this.prefetcher = null
    prefetcher.cancel()
    this.onChange()
  }

  /** 一块合成好了: 按它最后一句所在分节更新进度 */
  private markChunk(chunk: ListenChunk, order: number[]) {
    const last = chunk.sentences[chunk.sentences.length - 1]
    if (!last) return
    const pos = order.indexOf(sectionOf(last.key))
    if (pos < 0) return
    const done = Math.min(this._total, pos + (last.sectionEnd ? 1 : 0))
    if (done > this._done) {
      this._done = done
      this.onChange()
    }
  }

  private async watch(prefetcher: ChunkPrefetcher<never>, order: number[]) {
    while (this.prefetcher === prefetcher) {
      await sleep(500)
      if (this.prefetcher !== prefetcher) return
      if (prefetcher.growing) {
        this.onChange()
        continue
      }
      // 没有更多可合成的了: 全部成功时按实际章数收尾; 出错时保留已完成的进度
      if (!this._failed) {
        this._total = Math.max(order.length, 1)
        this._done = order.length
      }
      this.prefetcher = null
      prefetcher.cancel()
      this.onChange()
      return
    }
  }
}
