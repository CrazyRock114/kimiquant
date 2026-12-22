/**
 * 共享 mutation hooks — 消除多页面重复的 useMutation 调用。
 */
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { api } from './api'
import { QK } from './queryKeys'
import { toast } from '@/components/Toast'

/** 切换实时行情 — Layout / Data / Monitoring 共用，统一处理回弹原因与结果提示 */
export function useToggleRealtimeQuotes() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (enabled: boolean) => api.updateRealtimeQuotes(enabled),
    onSuccess: (data, enabled) => {
      qc.invalidateQueries({ queryKey: QK.preferences })
      qc.invalidateQueries({ queryKey: QK.quoteStatus })
      if (!enabled) {
        toast('实时行情已关闭', 'success')
        return
      }
      if (data.realtime_quotes_enabled !== false) {
        toast('实时行情已开启', 'success')
        return
      }
      // 以下均为后端未开启时的回弹分支（HTTP 4xx/5xx 异常已由 request 层统一 toast）
      if (data.error === 'watchlist_empty') {
        toast('自选实时模式需要先在「自选」页添加标的', 'error')
      } else if (data.error) {
        toast(`实时行情开启失败：${data.error}`, 'error')
      } else if (data.realtime_allowed === false) {
        toast('当前档位不支持实时行情：未配置 TickFlow Key 时仅支持历史日K。在「凭据与能力」配置 Key 后，免费档可开启自选股实时。', 'error')
      } else {
        toast('实时行情未能开启', 'error')
      }
    },
  })
}

/** 更新行情轮询间隔 — Layout / Data 共用 */
export function useUpdateQuoteInterval() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: (v: number) => api.updateQuoteInterval(v),
    onSuccess: (data) => {
      qc.setQueryData(QK.quoteInterval, data)
      qc.invalidateQueries({ queryKey: QK.quoteStatus })
    },
  })
}

interface WatchlistBatchAddInput {
  symbols: string[]
  groupId?: string | null
}

/** 批量添加自选 — Screener / 截图导入共用 */
export function useWatchlistBatchAdd() {
  const qc = useQueryClient()
  return useMutation({
    mutationFn: ({ symbols, groupId }: WatchlistBatchAddInput) =>
      api.watchlistBatchAdd(symbols, '', groupId),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: QK.watchlist })
      // 前缀匹配: 实际 key 为 ['watchlist-enriched', extColumnsParam],
      // 不能用 QK.watchlistEnriched()(= undefined) 精确匹配, 否则列表不刷新。
      qc.invalidateQueries({ queryKey: ['watchlist-enriched'] })
    },
  })
}
