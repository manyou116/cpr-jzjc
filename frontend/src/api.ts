import type { Account, Banks, Config, ErrorTrigger, Group, Job, Report, Protection, FilterStatus } from './types'

export class HostTimeout extends Error {}
export interface AccountCursor { sync?: string; refresh?: boolean; rows: Account[]; offset: number; limit: 50 | 10 }

export async function request<T>(method: string, path: string, body?: unknown): Promise<T> {
  const host = window.codexProxyPlugin
  if (!host || host.version !== 2) throw new Error('请从 Codex Proxy RS 的插件页面打开')
  const [route, query] = path.split('?')
  // 大列表按正文大小分页；快照变化时从头读取，避免进度刷新拼接不同版本的数据。
  for (let attempt = 0; attempt < 3; attempt++) {
    const params = new URLSearchParams(query)
    let merged: any
    let previousOffset = 0
    let snapshot: string | undefined
    let field: string | undefined
    while (true) {
      const reply = await host.request({ method, path: route!, query: params.toString(), ...(body === undefined ? {} : { contentType: 'application/json', body: JSON.stringify(body) }) })
      let value: any
      try { value = JSON.parse(new TextDecoder().decode(reply.body)) } catch { throw new Error('插件响应格式无效') }
      if (reply.status === 409 && value?.error?.code === 'pagination_changed' && method === 'GET') break
      if (reply.status === 504 && value?.error?.code === 'host_timeout') throw new HostTimeout(value.error.message)
      if (reply.status < 200 || reply.status >= 300) throw new Error(value?.error?.message || `请求失败（HTTP ${reply.status}）`)
      const page = value.pagination
      if (!page) {
        if (merged) throw new Error('插件分页响应无效')
        return value as T
      }
      if (method !== 'GET' || !['jobs', 'accounts', 'models', 'protections', 'groups'].includes(page.field) || !Array.isArray(value[page.field]) || typeof page.snapshot !== 'string') throw new Error('插件分页响应无效')
      if (!merged) {
        merged = value; snapshot = page.snapshot; field = page.field
      } else {
        if (page.snapshot !== snapshot || page.field !== field) throw new Error('插件分页快照无效')
        merged[field!].push(...value[field!])
      }
      if (page.nextOffset === null) {
        delete merged.pagination
        return merged as T
      }
      if (!Number.isSafeInteger(page.nextOffset) || page.nextOffset <= previousOffset) throw new Error('插件分页未前进，请刷新')
      previousOffset = page.nextOffset
      params.set('pageOffset', String(page.nextOffset))
      params.set('pageSnapshot', snapshot!)
    }
  }
  throw new Error('数据正在更新，请稍后重试')
}
export interface Bootstrap { revision?: string; config: Config; configRevision: number; groups: Group[]; keys: { id: string; name: string }[]; jobs: Job[]; banks: Banks; nextDue: number | null; scheduleError: string | null; errorTrigger?: ErrorTrigger }
export const api = {
  bootstrap: () => request<Bootstrap>('GET', 'api/bootstrap?progress=1'),
  accounts: async (onPage?: (accounts:Account[])=>void, cursor: AccountCursor = {rows:[],offset:0,limit:50}, active=()=>true) => {
    let syncedAt: number | undefined
    const seen = new Set(cursor.rows.map(row=>row.id))
    while (active()) {
      const { offset, limit } = cursor
      let page: { accounts: Account[]; nextOffset: number | null; syncedAt?: number }
      try {
        page = await request('GET', `api/accounts?offset=${offset}&limit=${limit}${cursor.sync ? '&sync='+encodeURIComponent(cursor.sync) : ''}${cursor.refresh && offset === 0 ? '&refresh=1' : ''}`)
      } catch (err) {
        if (!(err instanceof HostTimeout) || limit !== 50) throw err
        // Keep the absolute offset; switch once per load, not once per page.
        cursor.limit = 10
        await new Promise(resolve=>setTimeout(resolve, 500))
        continue
      }
      if (!active()) break
      if (page.nextOffset !== null && (!Number.isSafeInteger(page.nextOffset) || page.nextOffset <= offset || page.nextOffset !== offset + page.accounts.length)) throw new Error('账户分页未前进，请刷新')
      for (const a of page.accounts) {
        if (seen.has(a.id)) throw new Error('账户列表发生变化，请刷新后重试')
        seen.add(a.id)
      }
      cursor.rows.push(...page.accounts)
      cursor.offset = cursor.rows.length
      if (page.nextOffset === null) { syncedAt=page.syncedAt; break }
      onPage?.(cursor.rows)
    }
    return { accounts:cursor.rows, syncedAt }
  },
  models: (key: string) => request<{ models: string[] }>('GET', `api/models?keyId=${encodeURIComponent(key)}`),
  progress: (since?: string) => request<{ revision: string; changed: boolean; delta?:boolean; previousRevision?:string; removedJobIds?:string[]; filterStatus?:FilterStatus; dispatchReady?: boolean; dispatchWorkers?: number; dispatchLimit?: number; jobs: Job[] | null; nextDue: number | null; scheduleError: string | null; errorTrigger?: ErrorTrigger }>('GET', `api/progress${since === undefined ? '' : `?since=${encodeURIComponent(since)}&delta=1`}`),
  jobs: () => request<{ revision?:string; jobs: Job[]; banks: Banks; nextDue: number | null; scheduleError: string | null; errorTrigger?: ErrorTrigger }>('GET', 'api/jobs'),
  trends: (ids:string[]) => request<{trends:Record<string,Job[]>}>('GET', `api/trends?ids=${encodeURIComponent(JSON.stringify(ids))}`),
  timeline: (accountId: string) => request<{rows:Job[]}>('GET', `api/timeline?accountId=${encodeURIComponent(accountId)}`),
  report: (id: string) => request<Report>('GET', `api/report?id=${encodeURIComponent(id)}`),
  save: (config: Config, revision: number) => request<{ revision: number; config: Config }>('POST', 'api/config', { config, revision }),
  previewConfig: (config: unknown) => request<{ config: Config }>('POST', 'api/config/preview', { config }),
  audio: (accountIds: string[], requestId: string) => request<{submitted:string[]}>('POST', 'api/submit-audio', { accountIds, requestId }),
  submit: (accountIds: string[], requestId: string) => request<{submitted:string[]}>('POST', 'api/submit', { accountIds, requestId }),
  protections: (id?:string) => request<{protections: Protection[], error:string|null}>('GET', id ? `api/protection?accountId=${encodeURIComponent(id)}` : 'api/protection?brief=1'),
  filterStatus: () => request<FilterStatus>('GET', 'api/protection/status'),
  release: (expected: Record<string, string>) => request<{released: number}>('POST','api/protection/release',{expected}),
  recheck: (accountIds: string[], requestId: string) => request<{submitted:string[]}>('POST','api/protection/recheck',{accountIds,requestId}),
  dispatch: () => request<{ ok: boolean }>('POST', 'api/dispatch', {}),
  cancel: (id?: string, source?: 'manual' | 'schedule' | 'error_code' | 'recovery') => request('POST', 'api/cancel', { id, source }),
  delete: (id: string) => request('POST', 'api/delete', { id }),
  deleteMany: (ids: string[]) => request<{ deleted: number; skipped: number }>('POST', 'api/delete', { ids }),
  retryDisable: (id: string) => request('POST', 'api/retry-disable', { id }),
  retryGroup: (id: string) => request('POST', 'api/retry-group', { id }),
  groups: () => request<{ groups: Group[] }>('GET', 'api/groups'),
  moveSelected: (accountIds: string[], groupId: string) => request<{
    moved: string[]; unchanged: string[]; skipped: string[]; unverified: string[]
  }>('POST', 'api/move-group', { accountIds, groupId }),
  moveAccountGroup: (accountId: string, group: 'normal' | 'degraded') => request<{ moved: boolean }>('POST', `api/move-${group}`, { accountId }),
  bank: (operation: 'check' | 'apply' | 'rollback' | 'builtin') => request<Banks>('POST', `api/banks/${operation}`, {}),
}
const dateFormatter=new Intl.DateTimeFormat('zh-CN',{year:'numeric',month:'numeric',day:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false})
export const date = (value: number | string | null | undefined) => value ? dateFormatter.format(new Date(value)) : '—'
export const percent = (n: number | null | undefined) => n == null ? '—' : `${(n * 100).toFixed(1)}%`
export const active = (job?: Job) => !!job && ['queued', 'running'].includes(job.status)
export const verdict = (s: string) => ({ audio_accepted: '音频已接受', not_measured: '非实测', degraded: '确认降智', suspected: '疑似降智', low_confidence: '低置信度复测', inconclusive: '证据不足', no_match: '未降智', queued: '排队中', running: '检测中', failed: '检测失败', interrupted: '已中断', cancelled: '已取消', completed: '已完成' }[s] || s || '尚未检测')
export const statusLabels: Record<string, string> = { normal: '正常', error: '异常', quota_paused: '额度暂停', quota_exhausted: '额度耗尽', rate_limited: '限流' }
export const status = (a: Account) => !a.enabled ? '已停用' : (statusLabels[a.status] || a.status)
