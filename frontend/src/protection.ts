import type { Protection } from './types'

export const protectionActions: Record<string, string> = {
  paused:'确认降智，临时暂停', renewed:'仍然降智，已续期', degraded:'仍然降智，继续暂停',
  recovered:'复检通过，已解除', healthy:'复检通过，按设置保留暂停', manual:'手动解除',
  failed:'复检失败，未解除', cancelled:'已取消复检', inconclusive:'证据不足，未解除',
  pending:'等待保存保护记录', stale:'记录、策略或期限已变化，未应用结果',
}
export function isPaused(r: Protection | undefined, now: number) {
  return !!r && r.releasedAt == null && (r.requireRecovery || r.pausedUntil > now)
}
export function protectionLabel(r: Protection, now: number) {
  if (r.releasedAt != null) return r.events.at(-1)?.action === 'manual' ? '手动解除' : '复检恢复'
  if (r.requireRecovery) return r.maxPausedUntil <= now ? '超期仍暂停' : '等待恢复'
  if (r.pausedUntil <= now) return '到期解除'
  const m = Math.ceil((r.pausedUntil-now)/60000)
  return `暂停剩余 ${m >= 60 ? `${Math.floor(m/60)}小时` : ''}${m%60 ? `${m%60}分` : ''}`
}
