<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, shallowRef, watch } from 'vue'
import { Activity, AudioLines, BatteryLow, CalendarClock, CalendarMinus, Moon, Sun, ChevronRight, CircleAlert, CircleCheck, History, ListChecks, Play, RefreshCw, RotateCcw, ScrollText, Search, Settings2, ShieldAlert, Square, TriangleAlert, Users, X, Zap } from '@lucide/vue'
import { ZButton } from '@codex-proxy/ui/button'
import { ZInput } from '@codex-proxy/ui/input'
import { ZSelect } from '@codex-proxy/ui/select'
import { ZCheckbox } from '@codex-proxy/ui/checkbox'
import { ZTable, type TableColumn, type TableSort } from '@codex-proxy/ui/table'
import { ZPagination } from '@codex-proxy/ui/pagination'
import { ZDialog } from '@codex-proxy/ui/dialog'
import { planLabel, planStyle } from './plans'
import Settings from './components/Settings.vue'
import AccountTimeline from './components/AccountTimeline.vue'
import { api, HostTimeout, type AccountCursor, active, date, percent, status, statusLabels, verdict } from './api'
import { createRequestId } from './request-id'
import { isPaused, protectionActions, protectionLabel } from './protection'
import type { Account, Banks, Config, Protection, FilterStatus, ErrorTrigger, Group, Job, Report, TriggerCode } from './types'

type Tone = 'success' | 'danger' | 'warning' | 'info' | 'primary' | 'neutral'
type Diagnostics = NonNullable<Report['attempts'][number]['diagnostics']>

const tab = ref('accounts'), loading = ref(true), busy = ref(false), error = ref(''), notice = ref('')
const tabs = [{ key:'accounts', label:'账户检测', icon:Users }, { key:'settings', label:'参数配置', icon:Settings2 }, { key:'history', label:'检测历史', icon:History }]
const accounts = shallowRef<Account[]>([]), jobs = shallowRef<Job[]>([]), config = ref<Config>(), banks = ref<Banks>()
const allGroups = ref<Group[]>([])
const settingsSection = ref('request')
const keys = ref<{ id:string; name:string }[]>([]), revision = ref(0), settingsKey = ref(0), nextDue = ref<number|null>(null), scheduleError = ref<string|null>(null)
const errorTrigger = ref<ErrorTrigger>()
const search = ref(''), plan = ref(''), state = ref(''), group = ref(''), resultFilter = ref(''), page = ref(1), preferredSize = ref<number>(), selected = ref<string[]>([])
const pageSize = computed({
  get:()=>preferredSize.value ?? (accounts.value.length>=300 ? 20 : 100),
  set:(size:number)=>{preferredSize.value=size},
})
const queueOnly = ref(false), stageFilter = ref('')
const duties = {
  onDuty: {label:'当班', icon:Sun, tone:'success'},
  offDuty: {label:'非当班', icon:Moon, tone:'info'},
  quotaReached: {label:'班次达限', icon:BatteryLow, tone:'warning'},
  unknown: {label:'无排班信息', icon:CalendarMinus, tone:'neutral'},
}
const dutyFilter = ref<keyof typeof duties | ''>('')
const dutyOf = (a: Account) => a.scheduleDuty ?? 'unknown'
const onSchedule = (a: Account) => a.scheduleDuty !== 'offDuty' && a.scheduleDuty !== 'quotaReached'
const showDuty = computed(() => accounts.value.some(a=>a.scheduleDuty) || !!dutyFilter.value)
const stageOptions = [{value:'',label:'全部进度'},{value:'running',label:'检测中'},{value:'queued',label:'排队中'}]
const resultOptions = [{value:'',label:'全部检测结果'},{value:'degraded',label:'降智'},{value:'no_match',label:'未降智'},{value:'other',label:'其他'}]
const resultCategory = (job?: Job) => !job?.cachedAt && job?.status === 'completed' && ['degraded','no_match'].includes(job.verdict) ? job.verdict : 'other'
const historySearch = ref(''), historyVerdict = ref(''), historyPage = ref(1), historySize = ref(20), historySelected = ref<string[]>([])
const report = ref<Report>(), reportOpen = ref(false), roundIndex = ref(0), showAllModels = ref(false)
const confirmIds = ref<string[]>([]), confirmOpen = ref(false)
const audioCheck = ref(false), audioBatch = ref<string[]>([]), audioSkipped = ref(0)
const audioStats = computed(() => {
  const stats = {pending:0, accepted:0, degraded:0, unknown:0}
  for(const id of audioBatch.value) {
    const j = jobById.value.get(id)
    if(!j) stats.unknown++
    else if(active(j)) stats.pending++
    else if(j.verdict==='audio_accepted') stats.accepted++
    else if(j.verdict==='degraded') stats.degraded++
    else stats.unknown++
  }
  return stats
})
const deleteIds = ref<string[]>([]), deleteOpen = ref(false)
let timer: ReturnType<typeof setTimeout> | undefined, clockTimer: ReturnType<typeof setInterval> | undefined, polling = false, disposed = false, failures = 0, progressRevision: string | undefined
const clock = ref(Date.now())
const requestIds = new Map<string,string>()
const leases = shallowRef(new Map<string,Protection>())
const monitor = ref<FilterStatus>()
const serverOffset = ref(0), protectionError = ref(''), pausedOnly = ref(false)
const filterTime = computed(() => clock.value + serverOffset.value)
const accountById=computed(()=>new Map(accounts.value.map(a=>[a.id,a])))
const selectedIds=computed(()=>new Set(selected.value))
const selectedHistoryIds=computed(()=>new Set(historySelected.value))
const groupById=computed(()=>new Map(allGroups.value.map(g=>[g.id,g.name])))
const jobById=computed(()=>new Map(jobs.value.map(j=>[j.id,j])))
const expiresAt=ref(Infinity), activeLeases=shallowRef(new Set<string>())
function indexLeases(){
  const now=filterTime.value, ids=new Set<string>(); let next=Infinity
  for(const [id,row] of leases.value)if(isPaused(row,now)){ids.add(id); if(!row.requireRecovery) next=Math.min(next,row.pausedUntil)}
  activeLeases.value=ids; expiresAt.value=next
}
watch(filterTime,t=>{if(t>=expiresAt.value)indexLeases()})
const paused = (id:string) => activeLeases.value.has(id)
const pausedCount = computed(() => accounts.value.filter(a => paused(a.id)).length)
const overdueCount = computed(() => {
  let count=0
  for (const id of activeLeases.value) {
    const row=leases.value.get(id)
    if(row?.requireRecovery && row.maxPausedUntil<=filterTime.value) count++
  }
  return count
})
const capacity = computed(() => {
  const pool=accounts.value.filter(a=>a.enabled && a.supported && a.status==='normal' && onSchedule(a))
  return {total:pool.length, remaining:pool.filter(a=>!paused(a.id)).length}
})
const showProtection = computed(() => config.value?.protection?.enabled || leases.value.size>0)
const chosenPaused = computed(() => chosen.value.filter(a=>paused(a.id)).map(a=>a.id))
const detailId = ref(''), detailOpen = ref(false), releaseOpen = ref(false), onlyRecovery = ref(false)
const detailLease = shallowRef<Protection>()
watch([detailId,detailOpen,leases],async ([id,open],_,invalidate)=>{
  if(!open || !id)return
  let stale=false; invalidate(()=>{stale=true})
  detailLease.value=undefined
  try {
    const result=await api.protections(id)
    if(!stale)detailLease.value=result.protections.find(r=>r.accountId===id)
  } catch(e){if(!stale){detailOpen.value=false;error.value=(e as Error).message}}
})
const detailAccount = computed(() => accountById.value.get(detailId.value))
const releaseVersions = ref<Record<string,string>>({})
const detailNext = computed(() => {
  const lease=detailLease.value, p=config.value?.protection
  if (!lease || !paused(lease.accountId)) return '—'
  if (!detailAccount.value?.enabled) return '系统已停用'
  if (!p?.enabled || !p.autoCheck) return '自动复检已关闭'
  if (!lease.requireRecovery && lease.nextCheckAt >= lease.pausedUntil) return '到期前无计划'
  return lease.nextCheckAt <= filterTime.value ? '已到期，等待后台处理' : date(lease.nextCheckAt)
})
let loadingLeases = 0, pendingLeaseFetch = false, appliedRevision: number | undefined
async function refreshProtection(force=false,pushed?:FilterStatus) {
  if (!config.value?.protection || (pendingLeaseFetch && !force)) return
  pendingLeaseFetch=true
  const seq=++loadingLeases
  try {
    const status=pushed ?? await api.filterStatus()
    if (seq!==loadingLeases || disposed) return
    serverOffset.value=status.serverTime-Date.now()
    const changed=force || appliedRevision!==status.revision || !!protectionError.value
    monitor.value=status
    if (changed) {
      const data=await api.protections()
      if (seq!==loadingLeases || disposed) return
      leases.value=new Map(data.protections.map(r=>[r.accountId,r]))
      indexLeases()
      appliedRevision=status.revision
      protectionError.value=data.error || ''
    }
  } catch(e) { if(seq===loadingLeases) { monitor.value=undefined; protectionError.value=(e as Error).message } }
  finally { if(seq===loadingLeases) pendingLeaseFetch=false }
}
function confirmRelease(ids:string[]) {
  releaseVersions.value=Object.fromEntries(ids.filter(paused).map(id=>[id,leases.value.get(id)!.lastJobId]))
  if (!Object.keys(releaseVersions.value).length) return
  detailOpen.value=false; releaseOpen.value=true
}
async function release() {
  await action(async()=>{
    try {
      const result=await api.release(releaseVersions.value)
      notice.value=`已手动解除 ${result.released} 个账户的降智保护。`
      selected.value=selected.value.filter(id=>!(id in releaseVersions.value))
    } finally { releaseOpen.value=false; await refreshProtection(true) }
  })
}
const plans = computed(() => [{ value:'',label:'全部订阅' }, ...Array.from(new Set(accounts.value.map(a => a.planType || 'unknown'))).sort().map(p => ({ value:p,label:p }))])
const groups = computed(() => [{ value:'',label:'全部分组' }, {value:'__ungrouped__',label:'未分组'}, ...Array.from(new Map(accounts.value.flatMap(a => a.groups).map(g => [g.id,g])).values()).map(g => ({value:g.id,label:g.name}))])
const statuses = computed(() => [{value:'',label:'全部账户状态'},{value:'disabled',label:'已停用'},...Array.from(new Set(accounts.value.map(a => a.status))).map(s => ({ value:s,label:statusLabels[s] || s }))])
const accountTone = (a: Account): Tone => !a.enabled ? 'neutral' : ({ normal:'success', error:'danger', quota_paused:'warning', quota_exhausted:'warning', rate_limited:'warning' } as Record<string,Tone>)[a.status] || 'info'
const byAccount = computed(() => {
  const grouped = new Map<string,Job[]>()
  for (const job of jobs.value) {
    const rows=grouped.get(job.accountId)
    if(rows) rows.push(job)
    else grouped.set(job.accountId,[job])
  }
  return grouped
})
// Do not promote an unfinished job's provisional verdict. Only account browsing
// uses a previous conclusion; reports and history retain their own job state.
const keepLast = (j:Job) => active(j) || (j.probeMode==='audio' && !['no_match','degraded'].includes(j.verdict))
const accountResults = computed(() => {
  const results = new Map<string,Job>()
  for(const [id,rows] of byAccount.value) {
    const latest=rows[0]
    const result=keepLast(latest) ? rows.find(j=>resultCategory(j)!=='other') : latest
    if(result) results.set(id,result)
  }
  return results
})
const accountCategory = (a: Account) => a.supported ? resultCategory(accountResults.value.get(a.id)) : 'other'
const jobOf = (a: Account) => {
  const rows=byAccount.value.get(a.id)
  return stageFilter.value ? rows?.find(j=>j.status===stageFilter.value) : rows?.[0]
}
const previewSummary = ref(false)
const archiveRows = shallowRef<Job[]>([])
const archiveError = ref('')
const archiveOnly = ref(false)
const archiveName = ref('')
const archiveFocus=ref<string>()
async function openHistory(a:Account, focus?:string) {
  await action(async()=>{
    archiveRows.value=(await api.timeline(a.id)).rows
    archiveFocus.value=focus
    archiveName.value=a.email || a.name
    archiveOnly.value=true
  })
}
const reportRows = computed(() => {
  const r=report.value
  if(!r) return []
  const current=byAccount.value.get(r.accountId) ?? []
  const ids=new Set(current.map(j=>j.id))
  const rows=[...current,...archiveRows.value.filter(j=>j.accountId===r.accountId && j.summaryOnly && !ids.has(j.id))]
    .sort((a,b)=>b.createdAt-a.createdAt).slice(0,config.value?.retentionPerAccount ?? 100)
  // Old index entries have no latency. Use available diagnostics only for the open report.
  if(!r.attempts.length || r.cachedAt || isActive(r.status) || rows.find(j=>j.id===r.id)?.requestMs!=null) return rows
  let ms=0
  for(const a of r.attempts){
    if(a.diagnostics?.elapsedMs==null) return rows
    ms+=a.diagnostics.elapsedMs
  }
  return rows.map(j=>j.id===r.id ? {...j,requestMs:ms} : j)
})
const activeSets=computed(()=>{
  const all=new Set<string>(), locked=new Set<string>()
  for(const j of jobs.value) if(active(j)) {
    all.add(j.accountId)
    if(config.value?.fastMode || config.value?.protection?.enabled || j.source==='manual' || j.source==='recovery')locked.add(j.accountId)
  }
  return {all,locked}
})
const manualActive = (a:Account) => activeSets.value.locked.has(a.id)
const canSelect = (a: Account) => !loading.value && a.enabled && a.supported && !manualActive(a)
const canDetect = (a: Account) => canSelect(a) && onSchedule(a)
const searchNeedle=computed(()=>search.value.trim().toLowerCase())
const searchable=computed(()=>new Map(accounts.value.map(a=>[a.id,`${a.name} ${a.email || ''} ${a.id}`.toLowerCase()])))
const matching = computed(() => accounts.value.filter(a => {
  return (!plan.value || (a.planType || 'unknown') === plan.value)
    && (!state.value || (state.value === 'disabled' ? !a.enabled : a.enabled && a.status === state.value))
    && (!group.value || (group.value === '__ungrouped__' ? !a.groups.length : a.groups.some(g => g.id === group.value)))
    && (!searchNeedle.value || searchable.value.get(a.id)?.includes(searchNeedle.value))
    && (!pausedOnly.value || paused(a.id))
    && (!queueOnly.value || activeSets.value.all.has(a.id))
    && (!stageFilter.value || !!jobOf(a))
    && (!resultFilter.value || accountCategory(a) === resultFilter.value)
}))
// 排班计数受其他筛选条件影响，但不被当前排班标签自身限制。
const dutyCounts = computed(() => {
  const counts = {onDuty:0, offDuty:0, quotaReached:0, unknown:0}
  for (const a of matching.value) counts[dutyOf(a)]++
  return counts
})
const filtered = computed(() => dutyFilter.value ? matching.value.filter(a=>dutyOf(a)===dutyFilter.value) : matching.value)
const accountSort = ref<TableSort>()
const collator = new Intl.Collator('zh-CN', { numeric: true, sensitivity: 'base' })
const statusOrder = ['normal', 'rate_limited', 'quota_exhausted', 'quota_paused', 'error']
function accountSortValue(a: Account, key: string) {
  switch (key) {
    case 'identity': return a.name || a.email || a.id
    case 'plan': return planLabel(a.planType)
    case 'groups': return a.groups.map(g => g.name).sort(collator.compare).join('、')
    case 'status': return !a.enabled ? 6 : statusOrder.includes(a.status) ? statusOrder.indexOf(a.status) : 5
    case 'time': return jobOf(a)?.finishedAt || jobOf(a)?.createdAt || 0
    case 'result': {
      const job = jobOf(a)
      return !a.supported ? '暂不支持' : job ? verdict(shownVerdict(job)) : '尚未检测'
    }
    default: return ''
  }
}
const sortedAccounts = computed(() => {
  const sort = accountSort.value
  if (!sort) return filtered.value
  const direction = sort.direction === 'asc' ? 1 : -1
  return filtered.value.map(row => ({ row, value: accountSortValue(row, sort.key) }))
    .sort((a,b) => direction * collator.compare(String(a.value), String(b.value)))
    .map(item => item.row)
})
const visible = computed(() => sortedAccounts.value.slice((page.value-1)*pageSize.value,page.value*pageSize.value))
// A prune changes the oldest retained job ID, not every progress update.
const trends=shallowRef(new Map<string,{oldest:string; rows:Job[]}>())
const visibleTails=computed(()=>tab.value==='accounts' ? visible.value.flatMap(a=>{
  const jobs=byAccount.value.get(a.id)
  return jobs?.length && jobs.length<10 ? [[a.id,jobs[jobs.length-1].id]] : []
}) : [])
watch(()=>JSON.stringify(visibleTails.value),(_,__,invalidate)=>{
  let cancelled=false
  const task=setTimeout(async()=>{
    const missing=visibleTails.value.filter(([id,key])=>trends.value.get(id)?.oldest!==key)
    for(let i=0;i<missing.length && !cancelled;i+=20){
      const batch=missing.slice(i,i+20)
      try {
        const {trends:data}=await api.trends(batch.map(([id])=>id))
        if(cancelled || disposed) return
        const next=new Map(trends.value)
        for(const [id,oldest] of batch) next.set(id,{oldest,rows:data[id]??[]})
        trends.value=next
      } catch { return } // Live results remain available if archive storage is offline.
    }
  },100)
  invalidate(()=>{cancelled=true;clearTimeout(task)})
},{immediate:true})
function mergeTrend(id:string){
  const current=byAccount.value.get(id)??[], tail=trends.value.get(id)
  if(!tail || tail.oldest!==current.at(-1)?.id) return current
  const seen=new Set(current.map(j=>j.id))
  return [...current,...tail.rows.filter(j=>!seen.has(j.id))].sort((a,b)=>b.createdAt-a.createdAt).slice(0,Math.min(10,config.value?.retentionPerAccount??100))
}

// Preserve unchanged timeline arrays across progress deltas and clock ticks.
const visibleTrends=computed<Map<string,Job[]>>((prev)=>{
  const next=new Map<string,Job[]>()
  for(const a of visible.value){
    const rows=mergeTrend(a.id), old=prev?.get(a.id)
    next.set(a.id,old && rows.length===old.length && rows.every((j,i)=>j===old[i]) ? old : rows)
  }
  return next
})
const pageCandidates = computed(() => visible.value.filter(canSelect))
const chosen = computed(() => accounts.value.filter(a => selectedIds.value.has(a.id) && canSelect(a)))
const probeIds = computed(() => chosen.value.filter(onSchedule).map(a=>a.id))
const audioIds = computed(() => probeIds.value.filter(id=>!paused(id) && !activeSets.value.all.has(id)))
const recheckIds = computed(() => probeIds.value.filter(paused))
const allPage = computed(() => pageCandidates.value.length > 0 && pageCandidates.value.every(a => selectedIds.value.has(a.id)))
const dispatchLimit = ref<number>()
const retriesFor = (c?: Config) => c?.fastMode ? Math.min(1,c.failureRetries) : c?.failureRetries ?? 4
const queueStats = computed(() => {
  const now=filterTime.value, start=now-300000
  let flying=0, retries=0, oldest=now, done=0, failed=0, earliest=now
  for(const job of jobs.value) {
    if (active(job)) {
      if(job.inFlight) flying++
      else if(job.progress?.stage==='waiting_retry' || (job.roundAttempts && (job.nextAt ?? 0)>now)) retries++
      oldest=Math.min(oldest,job.createdAt)
    } else if(job.finishedAt && job.finishedAt>=start && job.finishedAt<=now) {
      if(!job.cachedAt && job.attemptCount && ['completed','failed'].includes(job.status)) {
        if(job.status==='failed') failed++
        else done++
        earliest=Math.min(earliest,job.createdAt)
      }
    }
  }
  const minutes=Math.max(1,Math.min(5,(now-earliest)/60000))
  const rate=(done+failed)/minutes
  const eta=rate && activeJobs.value && done+failed>=2 ? retryWait(Math.ceil(activeJobs.value/rate*60)*1000) : '—'
  return {flying,retries,done,failed,rate:rate.toFixed(1),eta,age:retryWait(Math.max(0,now-oldest))}
})
const queueCounts=computed(()=>{
  const counts={total:0,running:0,manual:0,schedule:0,error_code:0,recovery:0}
  for(const j of jobs.value) if(active(j)){
    counts.total++
    if(j.status==='running') counts.running++
    if(j.source==='manual'||j.source==='schedule'||j.source==='error_code'||j.source==='recovery') counts[j.source]++
  }
  return counts
})
const activeJobs = computed(() => queueCounts.value.total)
const manualJobs = computed(() => queueCounts.value.manual)
const scheduledJobs = computed(() => queueCounts.value.schedule)
const triggeredJobs = computed(() => queueCounts.value.error_code)
const recoveryJobs = computed(() => queueCounts.value.recovery)
const runningJobs = computed(() => queueCounts.value.running)
const queueBreakdown = computed(() => [['手动', manualJobs.value], ['定时', scheduledJobs.value], ['日志触发', triggeredJobs.value], ['恢复复检', recoveryJobs.value]].filter(([, n]) => n).map(([label, n]) => `${label} ${n}`).join(' · '))
const detectable = computed(() => accounts.value.filter(a => a.enabled && a.supported && onSchedule(a)).length)
const disabledCount = computed(() => accounts.value.filter(a => !a.enabled).length)
const degradedCount = computed(() => accounts.value.filter(a => accountCategory(a) === 'degraded').length)
const noMatchCount = computed(() => accounts.value.filter(a => accountCategory(a) === 'no_match').length)
const untestedCount = computed(() => accounts.value.filter(a => a.supported && !byAccount.value.has(a.id)).length)
const listMode = computed(() => pausedOnly.value ? 'paused' : queueOnly.value ? 'queue' : resultFilter.value === 'degraded' ? 'degraded' : resultFilter.value ? '' : 'all')
const autoPeriod = computed(() => {
  const s = config.value?.schedule
  if (!s?.enabled) return '已关闭'
  if (s.kind === 'daily') return `每日 ${s.time}`
  const m = s.intervalMinutes
  if (m < 60) return `每 ${m} 分钟`
  if (m % 60 === 0) return `每 ${m / 60} 小时`
  return `每 ${Math.floor(m / 60)} 小时 ${m % 60} 分`
})
const autoTitle = computed(() => {
  const s = config.value?.schedule
  if (!s?.enabled) return '定时检测已关闭，可在参数配置中开启'
  return s.kind === 'daily' ? `定时检测：每日 ${s.time}（${s.timezone}）` : `定时检测：每 ${s.intervalMinutes} 分钟`
})
const pad = (n: number) => String(n).padStart(2, '0')
const dayStart = (d: Date) => new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime()
function shortWhen(value: number) {
  const at = new Date(value), now = new Date(clock.value)
  const time = `${pad(at.getHours())}:${pad(at.getMinutes())}`
  const days = Math.round((dayStart(at) - dayStart(now)) / 86_400_000)
  if (days === 0) return time
  if (days === 1) return `明天 ${time}`
  return `${at.getMonth() + 1}月${at.getDate()}日 ${time}`
}
/** Compact past timestamp for dense lists; the full value goes into a tooltip. */
function when(value?: number | null) {
  if (!value) return '—'
  const diff = clock.value - value
  if (diff >= 0 && diff < 45_000) return '刚刚'
  if (diff >= 0 && diff < 3_600_000) return `${Math.max(1, Math.round(diff / 60_000))} 分钟前`
  const at = new Date(value), now = new Date(clock.value)
  const time = `${pad(at.getHours())}:${pad(at.getMinutes())}`
  const days = Math.round((dayStart(now) - dayStart(at)) / 86_400_000)
  if (days === 0) return `今天 ${time}`
  if (days === 1) return `昨天 ${time}`
  if (at.getFullYear() === now.getFullYear()) return `${at.getMonth() + 1}月${at.getDate()}日 ${time}`
  return `${at.getFullYear()}/${at.getMonth() + 1}/${at.getDate()}`
}
const nextRun = computed(() => config.value?.schedule.enabled ? nextDue.value : null)
const runWhen = computed(() => nextRun.value == null ? '—' : nextRun.value <= clock.value + 2000 ? '现在' : shortWhen(nextRun.value))
const triggerTone = computed<Tone>(() => !errorTrigger.value?.enabled ? 'neutral' : errorTrigger.value.error ? 'warning' : 'success')

const isActive = (s: string) => ['queued','running'].includes(s)
const shownVerdict = (j: Job | Report) => j.cachedAt ? 'not_measured' : isActive(j.status) || j.status !== 'completed' ? j.status : j.verdict
const verdictTone = (v: string): Tone => ({ audio_accepted:'success', degraded:'danger', suspected:'warning', low_confidence:'warning', inconclusive:'neutral', no_match:'success', queued:'info', running:'primary', failed:'warning', interrupted:'warning', cancelled:'neutral' } as Record<string,Tone>)[v] || 'neutral'
const sourceLabel = (source?: string, code?: TriggerCode | null) => source === 'recovery' ? '恢复复检' : source === 'schedule' ? '定时' : source === 'error_code' ? `日志触发${code ? ` ${code}` : ''}` : '手动'
const degradedModels = computed(() => new Set(config.value?.degradedModels ?? []))

const history = computed(() => jobs.value.filter(j => (!historySearch.value || `${j.accountName} ${j.accountId}`.toLowerCase().includes(historySearch.value.toLowerCase())) && (!historyVerdict.value || resultCategory(j) === historyVerdict.value)))
const historyCounts = computed(() => { const c: Record<string, number> = { degraded:0, no_match:0, other:0 }; for (const j of jobs.value) { const k = resultCategory(j); c[k] = (c[k] ?? 0) + 1 } return c })
const historyDeletable = (j: Job) => !active(j) && j.protectionAction!=='pending' && !['pending','attempting'].includes(j.disableState) && !['pending','attempting'].includes(j.groupState)
const historyCandidates = computed(() => history.value.filter(historyDeletable))
const selectedHistory = computed(() => jobs.value.filter(j => selectedHistoryIds.value.has(j.id) && historyDeletable(j)))
const allHistory = computed(() => historyCandidates.value.length > 0 && historyCandidates.value.every(j => selectedHistoryIds.value.has(j.id)))
const visibleHistory = computed(() => history.value.slice((historyPage.value-1)*historySize.value,historyPage.value*historySize.value))
const currentRound = computed(() => report.value?.rounds[roundIndex.value])
watch([search,plan,state,group,resultFilter,dutyFilter,stageFilter,queueOnly,pausedOnly,pageSize,accountSort], () => { page.value=1 })
watch([historySearch,historyVerdict,historySize], () => { historyPage.value=1 })
watch(filtered, a => { page.value=Math.min(page.value,Math.max(1,Math.ceil(a.length/pageSize.value))) })
watch(()=>tab.value==='history' ? history.value.length : undefined, count=>{
  if(count!==undefined) historyPage.value=Math.min(historyPage.value,Math.max(1,Math.ceil(count/historySize.value)))
})
watch(() => report.value?.id, () => { showAllModels.value=false })

const baseColumns: TableColumn<Account>[] = [{key:'select',label:'',kind:'selection',width:48},{key:'identity',label:'账户',sortable:true,kind:'identity',minWidth:250},{key:'plan',label:'订阅',sortable:true,kind:'custom',width:90},{key:'groups',label:'分组',sortable:true,kind:'custom',minWidth:140},{key:'status',label:'账户状态',sortable:true,kind:'custom',width:128},{key:'result',label:'检测结果',sortable:true,kind:'custom',minWidth:280},{key:'time',label:'检测时间',sortable:true,kind:'custom',width:150},{key:'actions',label:'操作',kind:'actions',width:270}]
const columns = computed(() => {
  const result = [...baseColumns]
  if (showProtection.value) {
    const compact: Record<string, number> = {identity:195,groups:100,result:200}
    const widths: Record<string, number> = {status:104,plan:76,time:130,actions:235}
    result.forEach((c,i)=>{
      if (compact[c.key]) result[i]={...c,minWidth:compact[c.key]}
      if (widths[c.key]) result[i]={...c,width:widths[c.key]}
    })
    result.splice(6,0,{key:'protection',label:'调度保护',kind:'custom',minWidth:165})
  }
  return result
})
const mobileSortOptions = [{value:'',label:'默认排序'}, ...baseColumns.filter(c => c.sortable).flatMap(c => [
  { value:c.key, label:c.label + '升序' }, { value:'-' + c.key, label:c.label + '降序' },
])]
const mobileSort = computed({
  get: () => accountSort.value ? (accountSort.value.direction === 'desc' ? '-' : '') + accountSort.value.key : '',
  set: (key: string) => { accountSort.value = key ? {key:key.replace(/^-/, ''), direction:key.startsWith('-') ? 'desc' : 'asc'} : undefined },
})
const historyColumns: TableColumn<Job>[] = [{key:'select',label:'',kind:'selection',width:48},{key:'account',label:'账户',kind:'identity',minWidth:230},{key:'result',label:'结论',kind:'custom',minWidth:240},{key:'model',label:'最高候选 / 快检回答',kind:'custom',minWidth:200},{key:'createdAt',label:'检测时间',kind:'custom',width:150},{key:'actions',label:'操作',kind:'actions',width:132}]

function selectOne(id:string,checked:boolean) { selected.value=checked ? Array.from(new Set([...selected.value,id])) : selected.value.filter(x => x !== id) }
function selectPage(checked:boolean) { const ids=new Set(pageCandidates.value.map(a => a.id)); selected.value=checked ? Array.from(new Set([...selected.value,...ids])) : selected.value.filter(id => !ids.has(id)) }
function selectHistoryOne(id:string,checked:boolean) { historySelected.value=checked ? Array.from(new Set([...historySelected.value,id])) : historySelected.value.filter(x => x !== id) }
function selectHistoryAll(checked:boolean) { const ids=new Set(historyCandidates.value.map(j => j.id)); historySelected.value=checked ? Array.from(new Set([...historySelected.value,...ids])) : historySelected.value.filter(id => !ids.has(id)) }
async function refreshJobs() { const r=await api.jobs(); jobs.value=r.jobs; banks.value=r.banks; nextDue.value=r.nextDue; scheduleError.value=r.scheduleError; errorTrigger.value=r.errorTrigger ?? errorTrigger.value; progressRevision=r.revision }
function progressText(j: Job | Report) {
  const p=j.progress
  if (j.status==='queued' && !p) return `${j.message} · 已排队 ${Math.max(0,Math.floor((clock.value-(j.createdAt ?? clock.value))/1000))} 秒`
  if (!p || !active(j as Job)) return j.message
  const labels: Record<string,string>={preparing:'正在准备挑战',requesting:'正在发送请求',waiting_response:'等待模型响应',receiving:'正在接收回答',waiting_validation:'已保存回答，等待校验',validating:'正在校验样本',waiting_score:'已获得有效样本，等待评分',scoring:'正在分析结果',waiting_retry:'等待重试',waiting_retest:'等待复测',cancelling:'正在取消检测',waiting_request:'本次调用剩余时间不足，等待下一次执行',next_challenge:j.message}
  const remaining=p.detail.nextAt ? Math.max(0,Math.ceil((p.detail.nextAt-clock.value)/1000)) : 0
  const attemptLimit='config' in j ? retriesFor(j.config)+1 : j.attemptLimit ?? 5
  if (p.stage==='waiting_retry' || p.stage==='waiting_retest') {
    const overdue=Math.max(0,Math.floor((clock.value-(p.detail.nextAt ?? clock.value))/1000))
    return `${j.message || labels[p.stage]}${j.roundAttempts ? `（本轮已尝试 ${j.roundAttempts}/${attemptLimit} 次）` : ''} · ${remaining>0 ? `${remaining} 秒后可执行` : `已到执行时间，排队 ${overdue} 秒`}`
  }
  const stale=Math.max(0,Math.floor((clock.value-(p.updatedAt || p.stageStartedAt))/1000))
  if (p.stage==='receiving' && stale>=8) return `进度已过期（${stale} 秒未更新），等待后台恢复`
  if (stale>=90) return `进度长时间未更新（${stale} 秒），等待后台恢复`
  const elapsed=Math.max(0,Math.floor((clock.value-p.stageStartedAt)/1000))
  const d=p.detail
  const traffic=d.outputBytes != null ? ` · 正文 ${(d.outputBytes/1024).toFixed(1)} KB` : d.receivedBytes ? ` · 流数据 ${(d.receivedBytes/1024).toFixed(1)} KB` : ''
  return `${labels[p.stage] || j.message} · ${elapsed} 秒${traffic}`
}
/** Secondary line under a verdict: live progress, failures and follow-up
    actions. Parts that only restate the verdict are dropped. */
const verdictLabels = new Set(['audio_accepted','degraded','suspected','low_confidence','inconclusive','no_match','queued','running','failed','interrupted','cancelled','completed'].flatMap(v => [verdict(v), `已${verdict(v)}`]))
function detailText(j: Job | Report) {
  const running = isActive(j.status)
  const message = running ? progressText(j) : (j.message || '').split('；').map(s => s.trim()).filter(s => s && !verdictLabels.has(s)).join('；')
  if (j.status !== 'failed' && (!running || (j.progress && j.progress.stage !== 'waiting_retry'))) return message
  const failure = 'attempts' in j
    ? (j.progress || !running ? j.attempts.at(-1)?.diagnostics?.failure : jobById.value.get(j.id)?.failure)
    : j.failure
  const code = failure?.code ?? failure?.httpStatus
  const reason = code != null ? `错误码 · ${code}` : failure?.classification ? `失败分类 · ${failure.classification}` : ''
  return [reason, message].filter(Boolean).join('；')
}
const detailClass = (j: Job | Report) => j.status === 'failed' || /失败/.test(j.message || '') ? 'text-danger' : ''
function diagText(d: Diagnostics) {
  return `耗时 ${(d.elapsedMs/1000).toFixed(1)} 秒${d.outputBytes != null ? ` · 正文 ${(d.outputBytes/1024).toFixed(1)} KB` : ''} · 流数据 ${(d.receivedBytes/1024).toFixed(1)} KB${d.budgetMs != null ? ` · 本次请求窗口 ${(d.budgetMs/1000).toFixed(1)} 秒` : ''}`
}
function retryWait(ms: number) {
  const seconds = Math.ceil(ms / 1000)
  const minutes = Math.floor(seconds / 60)
  const remainder = seconds % 60
  return minutes ? `${minutes} 分钟${remainder ? ` ${remainder} 秒` : ''}` : `${seconds} 秒`
}

const hybridReport = computed(() => report.value?.config.probeMode === 'audio_fingerprint')
const audioReport = computed(() => report.value?.config.probeMode === 'audio')
const candyReport = computed(() => report.value?.config.probeMode === 'candy')
const candyLabel = (job: Job) => job.answer == null ? '糖果题快检' : `糖果题快检 · 回答 ${job.answer}`
const reportTop = computed(() => {
  const s = report.value?.rounds.at(-1)?.score
  if (!s) return undefined
  return { model: s.prediction, label: s.results.find(r => r.model === s.prediction)?.label || s.prediction, probability: s.probability }
})
const thresholdShown = computed(() => { const p = report.value?.config?.degradedPercent ?? 0; return p > 0 && p < 100 })
const reportDegraded = computed(() => new Set(report.value?.config?.degradedModels ?? []))
const sortedResults = computed(() => [...(currentRound.value?.score?.results ?? [])].sort((a, b) => (b.probability ?? b.score ?? 0) - (a.probability ?? a.score ?? 0)))
// Ranking-only rounds have no probability: scale the bar by ranking score relative to the top candidate.
const barWidth = (r: { probability: number | null; score?: number }) => {
  if (r.probability != null) return r.probability * 100
  const scores = sortedResults.value.map(x => x.score ?? 0), max = Math.max(...scores), min = Math.min(...scores)
  return max > min ? ((r.score ?? 0) - min) / (max - min) * 100 : 0
}
const rankingOnly = computed(() => currentRound.value?.score != null && currentRound.value.score.probability == null)
const TOP_MODELS = 8
const shownResults = computed(() => showAllModels.value ? sortedResults.value : sortedResults.value.filter((r, i) => i < TOP_MODELS || reportDegraded.value.has(r.model)))
const hiddenModels = computed(() => sortedResults.value.length - sortedResults.value.filter((r, i) => i < TOP_MODELS || reportDegraded.value.has(r.model)).length)
const snapshot = computed(() => {
  const r = report.value, c = r?.config
  if (!r || !c) return []
  if(audioReport.value) return [['检测方式','音频快检'],['请求模型',c.requestModel],['音频样本','A1 · 440 Hz · 0.5 秒 · WAV'],['失败后重试','0 次'],['自动处理',r.source==='recovery' ? '恢复复检' : r.globalAudio ? '按降智处理设置' : '关闭']] as [string,string][]
  const common = [
    ['检测方式', hybridReport.value ? '模型指纹检测（含音频预检）' : candyReport.value ? '糖果题快检' : '模型指纹检测'],
    ['请求模型', c.requestModel], ['推理强度', c.reasoningEffort || '默认'], ['温度', c.temperature ?? '默认'], ['最大输出', `${c.maxOutputTokens} tokens`],
    ['失败后重试', `${retriesFor(c)} 次`], ['连续确认轮数', `${c.confirmationRounds} 轮`], ['单次请求超时', c.timeoutSeconds ? `${c.timeoutSeconds} 秒` : '宿主预算'],
  ] as [string, string | number][]
  if (candyReport.value) return [...common, ['标准答案', '21'], ['每轮题数', '1 道']]
  return [
    ...common, ['请求被拒绝后', !c.fastMode && c.requestRejectedAction==='disable' ? '停止账户调度' : '保留调度，下次继续检测'],
    ['降智判定阈值', `${c.degradedPercent}%`], ['低置信度阈值', `${c.lowConfidencePercent}%`],
    ['低置信度复测', `${c.lowConfidenceRetries} 次`], ['每轮挑战数', `${c.challengesPerRound ?? 1} 个`], ['判定规则', c.degradeRule === 'target_mismatch' ? '与目标模型不匹配' : '出现降级模型'], ['降智模型', c.degradedModels?.join('、') || '—'], ['检测器版本', r.bankCommit?.slice(0,12) || '—'], ['lm-detector 提交', r.engineCommit?.slice(0,12) || '—'],
  ] as [string, string | number][]
})
const recoveryMode = computed(()=>config.value?.protection?.recoveryMode ?? config.value?.probeMode)
const recoveryLabel = computed(()=>recoveryMode.value==='audio_fingerprint' ? '模型指纹检测（含音频预检）' : recoveryMode.value==='audio' ? '音频快检' : recoveryMode.value==='candy' ? '糖果题快检' : '模型指纹检测')
const recoveryCount = computed(()=>confirmIds.value.filter(paused).length)
const allRecovery = computed(()=>onlyRecovery.value || (!!confirmIds.value.length && recoveryCount.value===confirmIds.value.length))
const confirmAccounts = computed(() => confirmIds.value.map(id => accountById.value.get(id)).map(a => a ? a.email || a.name : ''))
const keyName = computed(() => keys.value.find(k => k.id === config.value?.keyId)?.name || config.value?.keyId || '—')

// A separate POST owns the model streams. Never block submit, progress or
// cancellation on it. CPR maintenance remains available without an open page.
const dispatchWorkers=ref(0)
let dispatching=0, dispatchAfter=0
function dispatchQueue(online=0) {
  if (disposed || Date.now()<dispatchAfter) return
  const wanted=Math.min(4,Math.ceil((config.value?.maxConcurrency ?? 8)/16))
  const missing=wanted-Math.max(online,dispatching)
  for(let i=0;i<missing;i++) {
    dispatching++
    void api.dispatch().catch((e:Error)=>{
      dispatchAfter=Date.now()+10000
      if(!disposed) error.value=`即时调度调用未完成，后台将检查队列。${e.message}`
    }).finally(()=>{dispatching--})
  }
}

async function refreshProgress() {
  const base=progressRevision, before=jobs.value
  const r=await api.progress(base)
  if (disposed || progressRevision!==base || before!==jobs.value) return
  if(r.delta && (r.previousRevision!==base || !base)) {progressRevision=undefined;return}
  progressRevision=r.revision; nextDue.value=r.nextDue; scheduleError.value=r.scheduleError; errorTrigger.value=r.errorTrigger ?? errorTrigger.value
  if (r.dispatchLimit) dispatchLimit.value = r.dispatchLimit
  dispatchWorkers.value=r.dispatchWorkers ?? 0
  if (r.dispatchReady) dispatchQueue(dispatchWorkers.value)
  void refreshProtection(false,r.filterStatus)
  if (!r.changed || !r.jobs) return
  const previousActions=jobById.value
  if (r.delta) {
    const remove=new Set(r.removedJobIds || [])
    if (!remove.size && !r.jobs.length) return
    for (const row of r.jobs) remove.add(row.id)
    const retained=jobs.value.filter(j=>!remove.has(j.id))
    const next:Job[]=[]
    let index=0
    // Delta positions are ascending final indices. Merge once instead of splicing per update.
    for(const row of r.jobs){
      const pos=row.position
      if(pos==null || !Number.isSafeInteger(pos) || pos<next.length || pos-next.length>retained.length-index){progressRevision=undefined;return}
      while(next.length<pos) next.push(retained[index++])
      next.push(row)
    }
    while(index<retained.length) next.push(retained[index++])
    jobs.value=next
  } else jobs.value=r.jobs
  if (r.jobs.some(j=>{
    const prev=previousActions.get(j.id)
    return (j.triggerGroupVerified && !prev?.triggerGroupVerified)
      || (j.disableState==='disabled' && prev?.disableState!==j.disableState)
      || (j.groupState==='moved' && prev?.groupState!==j.groupState)
  })) queueAccountRefresh()
  const current=report.value
  if (reportOpen.value && current) {
    const job=r.jobs.find(j=>j.id===current.id)
    if (job && (job.attemptCount!==current.attempts.length || job.roundCount!==current.rounds.length || job.status!==current.status || job.disableState!==current.disableState || job.groupState!==current.groupState || job.protectionAction!==current.protectionAction || job.triggerGroupVerified!==current.triggerGroupVerified)) {
      const updated=await api.report(current.id)
      if (reportOpen.value && report.value?.id===current.id) {
        const followingLatest=roundIndex.value>=current.rounds.length-1
        report.value=updated
        if (followingLatest) roundIndex.value=Math.max(0,updated.rounds.length-1)
      }
    } else if (job && report.value?.id===current.id) {
      report.value={...current,progress:job.progress,message:job.message}
    }
  }
}
function schedulePoll(delay?: number) {
  if (timer) clearTimeout(timer)
  if (disposed || document.hidden) return
  timer=setTimeout(poll,delay ?? (failures ? Math.min(30000,1000*2**failures) : (activeJobs.value || jobs.value.some(j=>[j.disableState,j.groupState].some(s=>['pending','attempting'].includes(s)))) ? 1000 : 10000))
}
async function poll() {
  if (disposed || document.hidden || polling) return
  polling=true
  try { await refreshProgress(); failures=0 } catch(e) { failures++; if (failures>=3) error.value=(e as Error).message }
  finally { polling=false; schedulePoll() }
}
function visibilityChanged() { if (document.hidden) {if(timer) clearTimeout(timer)} else {clock.value=Date.now(); if(refreshSince) queueAccountRefresh(); schedulePoll(0)} }

// Collapse bursts of move/disable events without blocking progress polling.
let refreshTimer:ReturnType<typeof setTimeout>|undefined
let refreshSince=0
function queueAccountRefresh(){
  if(disposed) return
  if(!refreshSince) refreshSince=Date.now()
  if(refreshTimer) clearTimeout(refreshTimer)
  refreshTimer=setTimeout(flushAccountRefresh,Math.max(0,Math.min(3000,refreshSince+30000-Date.now())))
}
function flushAccountRefresh(){
  refreshTimer=undefined
  if(disposed || document.hidden || accountPause.value) return
  if(accountProgress.value!==undefined || busy.value || loading.value){
    refreshTimer=setTimeout(flushAccountRefresh,1500)
    return
  }
  void loadAccounts().catch(e=>{if(!disposed) error.value=(e as Error).message})
}
let accountRead=0
const accountPause=shallowRef<{cursor:AccountCursor;message:string}>()
const accountProgress=ref<number>()
const accountSyncedAt=ref<number>()
async function loadAccounts(progressive=false, cursor:AccountCursor={rows:[],offset:0,limit:50,sync:createRequestId(),refresh:!progressive}) {
  if(cursor.refresh && cursor.offset===0){
    if(refreshTimer) clearTimeout(refreshTimer)
    refreshTimer=undefined;refreshSince=0
  }
  const seq=++accountRead
  const current=()=>!disposed && seq===accountRead
  accountPause.value=undefined
  accountProgress.value=cursor.offset
  let lastPaint=0
  try {
    const result=await api.accounts(rows=>{
      accountProgress.value=rows.length
      if(progressive && (!lastPaint || Date.now()-lastPaint>=600)){
        accounts.value=rows.slice();lastPaint=Date.now()
      }
    }, cursor, current)
    if(current()) {
      accounts.value=result.accounts
      accountSyncedAt.value=result.syncedAt
    }
  } catch(e) {
    if(!current()) return
    if(!(e instanceof HostTimeout)) throw e
    if(progressive) accounts.value=cursor.rows.slice()
    accountPause.value={cursor,message:e.message}
  } finally {
    if(current()) {
      accountProgress.value=undefined
      if(refreshSince && !refreshTimer && !accountPause.value) queueAccountRefresh()
    }
  }
}
function resumeAccounts() {
  const paused=accountPause.value
  if(paused) return action(()=>loadAccounts(!paused.cursor.refresh,paused.cursor))
}
function refreshAccounts() { return action(()=>loadAccounts()) }
async function action(fn: () => Promise<void>) { if(busy.value) return; busy.value=true; error.value=''; notice.value=''; try { await fn() } catch(e) { error.value=(e as Error).message } finally { busy.value=false; schedulePoll(0) } }
async function loadBootstrap() { const b=await api.bootstrap(); config.value=b.config; if(!b.configRevision) config.value.schedule.timezone=Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC'; revision.value=b.configRevision; banks.value=b.banks; keys.value=b.keys; allGroups.value=b.groups; jobs.value=b.jobs; progressRevision=b.revision; nextDue.value=b.nextDue; scheduleError.value=b.scheduleError; errorTrigger.value=b.errorTrigger; settingsKey.value++; await refreshProtection(true) }
async function load() {
  loading.value=true
  const results=await Promise.allSettled([loadBootstrap(),loadAccounts(true)])
  if(disposed) return
  for(const result of results) if(result.status==='rejected') error.value=result.reason.message
  loading.value=false
}
function openSubmit(ids:string[],recheck=false,audio=false) { audioCheck.value=audio; detailOpen.value=false; onlyRecovery.value=recheck; confirmIds.value=ids; confirmOpen.value=true }
async function submit() {
  await action(async () => {
    const signature=JSON.stringify([audioCheck.value,onlyRecovery.value,...[...confirmIds.value].sort()])
    let id=requestIds.get(signature)
    if (!id) { id=createRequestId(); requestIds.set(signature,id) }
    const {submitted: jobs} = await (audioCheck.value ? api.audio : onlyRecovery.value ? api.recheck : api.submit)(confirmIds.value,id)
    const skipped=confirmIds.value.length-jobs.length
    if(audioCheck.value) { audioBatch.value=jobs; audioSkipped.value=skipped }
    requestIds.delete(signature)
    if(jobs.length) { dispatchAfter=0; void dispatchQueue() }
    confirmOpen.value=false
    const submitted=new Set(confirmIds.value)
    selected.value=selected.value.filter(id => !submitted.has(id))
    await refreshJobs()
    if(audioCheck.value) {
      notice.value=jobs.length ? '' : '本批全部跳过：账户已暂停、非当班、不可用或正在检测。'
      return
    }
    notice.value=skipped ? `已提交 ${jobs.length} 个，跳过 ${skipped} 个（非当班、班次额度达限或任务冲突）。` : '检测任务已保存，已请求立即执行。'
  })
}
async function save(c:Config) {
  await action(async () => {
    const previous=config.value?.protection?.enabled
    const r=await api.save(c,revision.value)
    config.value=r.config
    dispatchLimit.value=undefined
    revision.value=r.revision
    settingsKey.value++
    // action() schedules a progress poll. A separate full list read could fail
    // pagination during active probes and mask a successful configuration save.
    notice.value=previous!==r.config.protection?.enabled
      ? '参数已保存。新任务使用新模式，已有任务继续检测并保留报告。'
      : '参数已保存。'
  })
}
async function bank(operation:'check'|'apply'|'rollback'|'builtin') { await action(async () => { banks.value=await api.bank(operation); notice.value=operation==='check' ? (banks.value.update.error ? '' : banks.value.update.available ? '发现可用更新。' : '当前指纹库已是最新内容。') : '指纹库版本已切换，新任务将使用此版本。' }) }
async function openReport(id:string) {
  const switching=reportOpen.value
  await action(async () => {
    const next=await api.report(id)
    if(switching && !reportOpen.value) return
    if(!switching || report.value?.accountId!==next.accountId || report.value?.id===id){
      archiveError.value=''
      archiveRows.value=[]
      try { archiveRows.value=(await api.timeline(next.accountId)).rows }
      catch { archiveError.value='较早的历史摘要暂时无法读取，仍可查看完整报告。' }
      if(switching && !reportOpen.value) return
    }
    previewSummary.value=false
    archiveOnly.value=false
    report.value=next
    roundIndex.value=0
    reportOpen.value=true
  })
}
async function cancel(id?:string, source?:'manual'|'schedule'|'error_code'|'recovery') { await action(async () => { await api.cancel(id,source); await refreshJobs() }) }
async function remove(id:string) { await action(async () => { await api.delete(id); historySelected.value=historySelected.value.filter(x=>x!==id); await refreshJobs() }) }
function openDelete(ids:string[]) { deleteIds.value=ids; deleteOpen.value=true }
async function removeSelected() { await action(async () => { const ids=deleteIds.value; const r=await api.deleteMany(ids); deleteOpen.value=false; const removed=new Set(ids); historySelected.value=historySelected.value.filter(id=>!removed.has(id)); await refreshJobs(); notice.value=`已删除 ${r.deleted} 条检测记录${r.skipped ? `，${r.skipped} 条正在执行或处理操作已跳过` : ''}。` }) }
async function retryDisable(id:string) { await action(async () => { await api.retryDisable(id); await refreshJobs(); await loadAccounts(); if(report.value?.id===id) report.value=await api.report(id) }) }
const moveOpen = ref(false), moveTarget = ref<string>(), moveError = ref('')
const moveRows = shallowRef<Account[]>([])
const moveOptions = computed(() => allGroups.value.map(g => ({value:g.id, label:g.name})))
const moveHiddenCount = computed(() => {
  const current = new Set(visible.value.map(a => a.id))
  return moveRows.value.filter(a => !current.has(a.id)).length
})
async function openMove() {
  await action(async () => {
    const rows = chosen.value
    if (rows.length > 1000) throw new Error('每次最多移入 1000 个账户，请分批操作。')
    if (!rows.length) return
    moveRows.value = rows
    moveTarget.value = undefined
    moveError.value = ''
    allGroups.value = (await api.groups()).groups
    if (!allGroups.value.length) throw new Error('暂无目标分组，请先在 CPR 创建分组。')
    moveOpen.value = true
  })
}
async function moveSelected() {
  const target = allGroups.value.find(g => g.id === moveTarget.value)
  if (!target) return
  await action(async () => {
    moveError.value = ''
    try {
      const result = await api.moveSelected(moveRows.value.map(a => a.id), target.id)
      const done = new Set([...result.moved, ...result.unchanged])
      // Only patch memberships confirmed by the host. Never re-fetch job history here.
      accounts.value = accounts.value.map(a => done.has(a.id) ? {...a, groups:[target]} : a)
      selected.value = selected.value.filter(id => !done.has(id))
      moveOpen.value = false
      const summary = [`已移入「${target.name}」${result.moved.length} 个账户`]
      if (result.unchanged.length) summary.push(`已在该组 ${result.unchanged.length} 个`)
      if (result.skipped.length) summary.push(`检测中或不可用，跳过 ${result.skipped.length} 个`)
      if (result.unverified.length) summary.push(`${result.unverified.length} 个未通过回读校验，请刷新账户核对`)
      if (result.unverified.length || !done.size) error.value = summary.join('；')
      else notice.value = summary.join('；')
    } catch (e) {
      moveError.value = `${(e as Error).message}。未清除选择，请刷新账户核对后再操作。`
    }
  })
}
const groupName = (id: string) => groupById.value.get(id) || id
const inGroup = (a: Account, id: string) => a.groups.length === 1 && a.groups[0]?.id === id
const processingAccounts = computed(() => new Set(jobs.value.filter(j => !historyDeletable(j)).map(j => j.accountId)))
const canMoveGroup = (a: Account, id: string) => a.supported && !busy.value && !inGroup(a, id) && !processingAccounts.value.has(a.id)
async function moveAccountGroup(a: Account, group: 'normal' | 'degraded', id: string) {
  await action(async () => {
    const { moved } = await api.moveAccountGroup(a.id, group)
    await loadAccounts()
    const name = a.email || a.name
    notice.value = moved ? `已将 ${name} 移入「${groupName(id)}」。` : `${name} 已在「${groupName(id)}」。`
  })
}
async function retryGroup(id:string) { await action(async () => { await api.retryGroup(id); await refreshJobs(); await loadAccounts(); if(report.value?.id===id) report.value=await api.report(id) }) }
onMounted(async () => { document.addEventListener('visibilitychange',visibilityChanged); clockTimer=setInterval(()=>{if(!document.hidden)clock.value=Date.now()},1000); await load(); schedulePoll(0) })
onUnmounted(() => { disposed=true; if(refreshTimer) clearTimeout(refreshTimer); if(timer) clearTimeout(timer); if(clockTimer) clearInterval(clockTimer); document.removeEventListener('visibilitychange',visibilityChanged) })
</script>

<template>
  <main class="app">
    <header class="topbar">
      <nav class="nav-tabs" aria-label="检测插件导航">
        <button v-for="t in tabs" :key="t.key" type="button" class="nav-tab" :class="{ active: tab===t.key }" :aria-current="tab===t.key ? 'page' : undefined" @click="tab=t.key"><component :is="t.icon" :size="16" aria-hidden="true" /><span>{{ t.label }}</span></button>
      </nav>
      <span v-if="banks" class="bank-chip" :title="`指纹库提交 ${banks.active.commit}`">指纹库 <code class="mono">{{ banks.active.commit.slice(0,7) }}</code><span aria-hidden="true">·</span>{{ banks.active.models.length }} 个模型</span>
    </header>

    <div v-if="error" class="notice tone-danger flash" role="alert"><CircleAlert :size="16" aria-hidden="true" /><span>{{ error }}</span><button type="button" class="flash-close" aria-label="关闭错误提示" @click="error=''"><X :size="15" /></button></div>
    <div v-if="notice" class="notice tone-success flash" role="status"><CircleCheck :size="16" aria-hidden="true" /><span>{{ notice }}</span><button type="button" class="flash-close" aria-label="关闭提示" @click="notice=''"><X :size="15" /></button></div>
    <div v-if="accountPause" class="notice tone-danger" role="alert">
      <span>{{ accountPause.message }}。已读取 {{ accountPause.cursor.offset }} 个账户，列表尚未加载完整。</span>
      <ZButton :disabled="busy || loading" @click="resumeAccounts">继续加载</ZButton>
    </div>
    <p v-if="loading || accountProgress !== undefined" class="loading-line">{{ accountProgress === undefined ? '正在读取插件配置…' : `正在读取账户，已读取 ${accountProgress} 个…` }}</p>

    <template v-if="tab==='accounts'">
      <section class="overview" :class="{ 'with-protection': showProtection }" aria-label="账户概览">
        <button type="button" class="ov-tile ov-filter tone-primary" :class="{ active: listMode==='all' }" :aria-pressed="listMode==='all'" :aria-label="`全部账户 ${accounts.length}`" aria-describedby="ov-all-foot" @click="dutyFilter='';stageFilter='';resultFilter='';queueOnly=false;pausedOnly=false">
          <span class="ov-head"><span class="ov-icon"><Users :size="15" /></span><span class="ov-label">全部账户</span></span>
          <span class="ov-value tabular">{{ accounts.length }}</span>
          <span id="ov-all-foot" class="ov-foot">可检测 {{ detectable }} · 已停用 {{ disabledCount }}</span>
        </button>
        <button type="button" class="ov-tile ov-filter" :class="[{ active: listMode==='queue' }, activeJobs ? 'tone-primary' : '']" :aria-pressed="listMode==='queue'" :aria-label="`检测队列 ${activeJobs}`" aria-describedby="ov-queue-foot" @click="stageFilter='';resultFilter='';queueOnly=true;pausedOnly=false">
          <span class="ov-head"><span class="ov-icon"><Activity :size="15" /></span><span class="ov-label">检测队列</span></span>
          <span class="ov-value tabular">{{ activeJobs }}</span>
          <span id="ov-queue-foot" class="ov-foot">{{ activeJobs ? `进行中 ${runningJobs} · 排队 ${activeJobs - runningJobs}` : '当前空闲' }}</span>
        </button>
        <button type="button" class="ov-tile ov-filter" :class="[{ active: listMode==='degraded' }, degradedCount ? 'tone-danger' : '']" :aria-pressed="listMode==='degraded'" title="排队和检测中的账户按上次有效检测结论统计" :aria-label="`确认降智 ${degradedCount}`" aria-describedby="ov-degraded-foot" @click="stageFilter='';resultFilter='degraded';queueOnly=false;pausedOnly=false">
          <span class="ov-head"><span class="ov-icon"><ShieldAlert :size="15" /></span><span class="ov-label">确认降智</span></span>
          <span class="ov-value tabular">{{ degradedCount }}</span>
          <span id="ov-degraded-foot" class="ov-foot">未降智 {{ noMatchCount }} · 未检测 {{ untestedCount }}</span>
        </button>
        <button v-if="showProtection" type="button" class="ov-tile ov-filter tone-warning" :class="{active: pausedOnly}" :aria-pressed="pausedOnly" :aria-label="`暂停调度 ${pausedCount}`" @click="stageFilter='';resultFilter='';queueOnly=false;pausedOnly=!pausedOnly">
          <span class="ov-head"><span class="ov-icon"><ShieldAlert :size="15" /></span><span class="ov-label">暂停调度</span></span>
          <span class="ov-value tabular">{{ pausedCount }}</span>
          <span class="ov-foot">恢复复检 {{ recoveryJobs }} · {{ config?.protection?.autoCheck && config?.protection?.enabled ? '自动复检' : '仅手动' }}</span>
        </button>
        <div class="ov-tile ov-status schedule-tile" :class="config?.schedule.enabled ? 'tone-success' : ''">
          <span class="ov-head"><span class="ov-icon"><CalendarClock :size="15" /></span><span class="ov-label">定时检测</span><span v-if="config?.schedule.enabled" class="pill dot tone-success">已开启</span></span>
          <span class="ov-value ov-text" :class="{ off: !config?.schedule.enabled }" :title="autoTitle">{{ autoPeriod }}</span>
          <span class="ov-foot next-run" :title="nextRun != null ? `下次自动检测：${date(nextRun)}` : '当前没有待执行的自动检测'">下次检测 <b>{{ runWhen }}</b></span>
          <span v-if="scheduleError" class="ov-foot text-warning" :title="scheduleError">{{ scheduleError }}</span>
        </div>
        <div class="ov-tile ov-status trigger-tile" :class="`tone-${triggerTone}`">
          <span class="ov-head"><span class="ov-icon"><Zap :size="15" /></span><span class="ov-label">日志触发</span><span v-if="errorTrigger?.enabled" class="pill dot" :class="`tone-${triggerTone}`">{{ errorTrigger.error ? '异常' : '监听中' }}</span></span>
          <template v-if="errorTrigger?.enabled">
            <span class="ov-value ov-codes" title="请求日志出现这些错误码时自动检测对应账户"><span v-for="c in errorTrigger.codes" :key="c" class="code-chip mono">{{ c }}</span></span>
            <span v-if="errorTrigger.error" class="ov-foot text-warning" :title="errorTrigger.error"><TriangleAlert :size="12" aria-hidden="true" /> {{ errorTrigger.error }}</span>
            <span v-else class="ov-foot" :title="errorTrigger.checkedAt ? `最近检查：${date(errorTrigger.checkedAt)}` : undefined">{{ errorTrigger.checkedAt ? `最近检查 ${when(errorTrigger.checkedAt)}` : '等待首次检查' }} · 累计触发 <b>{{ errorTrigger.matchedTotal }}</b> 次</span>
            <span class="ov-foot" :title="errorTrigger.matchedAt ? `最近命中：${errorTrigger.matchedAccount || '—'} · ${errorTrigger.matchedCode} · ${date(errorTrigger.matchedAt)}` : undefined">{{ errorTrigger.matchedAt ? `最近命中 ${errorTrigger.matchedAccount || '—'} · ${errorTrigger.matchedCode} · ${when(errorTrigger.matchedAt)}` : '暂无命中记录' }}</span>
          </template>
          <template v-else>
            <span class="ov-value ov-text off">未开启</span>
            <span class="ov-foot">在参数配置中填写触发错误码后启用</span>
          </template>
        </div>
      </section>

      <div v-if="showProtection || protectionError" class="guard-status">
        <span class="pill dot" :class="monitor?.ready && monitor.lastCall ? 'tone-success' : 'tone-warning'">{{ !monitor?.ready ? '名单未就绪' : !monitor.lastCall ? '尚未收到 OpenAI 调度回调' : '已收到 OpenAI 调度回调' }}</span>
        <span v-if="monitor?.lastCall">最近 {{ date(monitor.lastCall) }} · 本进程累计排除 {{ monitor.filtered }} 个候选</span>
        <span v-else>请在 CPR 高级设置中核对账号调度绑定范围</span>
        <span v-if="overdueCount" class="text-warning" role="alert">{{ overdueCount }} 个账户已超过提醒时间，仍暂停调度</span>
        <span v-if="pausedCount && capacity.remaining<=capacity.total*0.1" class="text-danger" role="alert">容量告警：排班允许且状态正常的账户中，未暂停 {{ capacity.remaining }} / {{ capacity.total }}，请检查复检情况</span>
        <span v-if="protectionError" class="text-danger">{{ protectionError }}</span>
      </div>
      <section class="panel list-panel">
        <div class="list-toolbar">
          <div class="list-filters">
            <ZInput v-model="search" class="list-search" placeholder="搜索名称、邮箱或账户ID" clearable aria-label="搜索账户"><template #prefix><Search :size="15" /></template></ZInput>
            <ZSelect v-model="plan" class="list-filter" :options="plans" aria-label="订阅类型筛选" />
            <ZSelect v-model="state" class="list-filter" :options="statuses" aria-label="账户状态筛选" />
            <ZSelect v-model="group" class="list-filter" :options="groups" aria-label="账户分组筛选" />
            <ZSelect v-model="resultFilter" class="list-filter" :options="resultOptions" aria-label="检测结果筛选" @change="queueOnly=false;pausedOnly=false" />
          </div>
          <div class="list-actions">
            <small v-if="accountSyncedAt" title="宿主中新增、删除或修改账户后，请点击刷新账户">上次同步 {{ new Date(accountSyncedAt).toLocaleString() }}</small>
            <ZButton :disabled="busy || loading || accountProgress !== undefined" @click="refreshAccounts"><template #icon><RefreshCw :size="15" /></template>刷新账户</ZButton>
            <ZButton type="primary" :disabled="busy || !probeIds.length" @click="openSubmit(probeIds)"><template #icon><Play :size="15" /></template>检测所选（{{ probeIds.length }}）</ZButton>
          </div>
        </div>
        <div v-if="showDuty" class="duty-filters tabular" role="group" aria-label="排班筛选">
          <button type="button" :aria-pressed="!dutyFilter" @click="dutyFilter=''">全部排班 <b>{{ matching.length }}</b></button>
          <button v-for="(d,key) in duties" :key="key" type="button" :aria-pressed="dutyFilter===key" @click="dutyFilter=dutyFilter===key?'':key">
            <component :is="d.icon" :size="14" aria-hidden="true" />{{ d.label }} <b>{{ dutyCounts[key] }}</b>
          </button>
          <span>排班以最近一次刷新账户为准</span>
        </div>
        <div v-if="config && (config.fastMode || config.maxConcurrency>16)" class="fast-stats tabular" :aria-label="config.fastMode ? '极速调度状态' : '并行调度状态'">
          <span class="fast-title"><Zap :size="14"/>{{ config.fastMode ? '极速调度' : '并行调度' }}</span>
          <span title="已发出但尚未收到回执的请求 / 动态上限；降速时不会打断在途请求">实际并发 <b>{{ queueStats.flying }} / {{ Math.min(dispatchLimit ?? config.maxConcurrency, 16*Math.max(1,dispatchWorkers)) }}</b></span>
          <span>排队 <b>{{ activeJobs-runningJobs }}</b></span>
          <span v-if="config.maxConcurrency>16" title="每个执行器最多 16 路；只有后台维护时最多 16 路">执行器 {{ dispatchWorkers }} · 设定上限 {{ config.maxConcurrency }}</span>
          <span>等待重试 <b>{{ queueStats.retries }}</b></span>
          <span v-if="activeJobs">最久未完成 <b>{{ queueStats.age }}</b></span>
          <span class="fast-period">近 5 分钟</span>
          <span>完成 <b>{{ queueStats.done }}</b> · 失败 <b>{{ queueStats.failed }}</b></span>
          <span title="以最近 5 分钟内保留的实际请求任务估算，含失败，不含旧版非实测记录。样本不足时不预计耗时。">{{ queueStats.rate }} 个/分钟<span v-if="activeJobs"> · 预计剩余 {{ queueStats.eta }}</span></span>
        </div>
        <div v-if="activeJobs" class="queue-bar">
          <span class="queue-text"><Activity :size="15" aria-hidden="true" /><span>队列中 <b class="tabular">{{ activeJobs }}</b> 个检测任务</span><span class="queue-parts">{{ queueBreakdown }}</span></span>
          <span class="queue-actions">
            <ZButton v-if="manualJobs" size="small" :disabled="busy" @click="cancel(undefined,'manual')"><template #icon><Square :size="12" /></template>停止手动队列</ZButton>
            <ZButton v-if="scheduledJobs" size="small" :disabled="busy" @click="cancel(undefined,'schedule')"><template #icon><Square :size="12" /></template>停止自动队列</ZButton>
            <ZButton v-if="recoveryJobs" size="small" :disabled="busy" @click="cancel(undefined,'recovery')">停止复检队列</ZButton>
            <ZButton v-if="triggeredJobs" size="small" :disabled="busy" @click="cancel(undefined,'error_code')"><template #icon><Square :size="12" /></template>停止日志触发队列</ZButton>
          </span>
        </div>
        <div class="selection-bar">
          <ZCheckbox :model-value="allPage" :disabled="!pageCandidates.length || busy" label="选择当前页" @change="selectPage" />
          <ZSelect v-model="stageFilter" class="list-filter" style="width:118px" :options="stageOptions" aria-label="检测进度筛选" />
          <span class="selection-count">已选 <b>{{ chosen.length }}</b> 个 · 匹配 <b>{{ filtered.length }}</b> 个<span v-if="chosen.length>probeIds.length"> · 排班跳过 {{ chosen.length-probeIds.length }} 个</span></span>
          <ZButton v-if="selected.length" size="small" variant="text" @click="selected=[]">清空选择</ZButton>
          <ZButton v-if="config?.probeMode!=='audio'" size="small" :disabled="busy || !audioIds.length || audioIds.length>10" @click="openSubmit(audioIds,false,true)"><template #icon><AudioLines :size="14" /></template>音频快检（{{ audioIds.length }}）</ZButton>
          <span v-if="config?.probeMode!=='audio' && audioIds.length>10" class="text-warning">音频快检每批最多 10 个，请分批选择</span>
          <ZButton v-if="chosen.length" size="small" :disabled="busy" @click="openMove">移入指定分组（{{ chosen.length }}）</ZButton>
          <ZButton v-if="recheckIds.length" size="small" :disabled="busy" @click="openSubmit(recheckIds,true)">立即复检（{{ recheckIds.length }}）</ZButton>
          <ZButton v-if="chosenPaused.length" size="small" :disabled="busy" @click="confirmRelease(chosenPaused)">解除暂停（{{ chosenPaused.length }}）</ZButton>
          <ZButton v-if="resultFilter || stageFilter || queueOnly || pausedOnly" size="small" variant="text" @click="stageFilter='';resultFilter='';queueOnly=false;pausedOnly=false">清除结果筛选</ZButton>
        </div>
        <div v-if="audioBatch.length" class="queue-bar tabular" role="status" aria-label="音频快检统计" style="margin:0 0 10px">
          <b>音频快检 · {{ audioBatch.length }} 个</b>
          <span v-if="audioStats.pending">待完成 {{ audioStats.pending }}</span>
          <span>音频已接受 {{ audioStats.accepted }}</span>
          <span :class="{'text-danger':audioStats.degraded}">确认降智 {{ audioStats.degraded }}</span>
          <span>无法判断 {{ audioStats.unknown }} · 跳过 {{ audioSkipped }}</span>
          <ZButton class="selection-tail" size="small" variant="text" @click="audioBatch=[]">收起统计</ZButton>
        </div>
        <ZSelect v-model="mobileSort" class="mobile-sort" :options="mobileSortOptions" aria-label="账户排序" />
        <ZTable class="account-table" :sort="accountSort" @sort-change="accountSort=$event" :columns="columns" :data="visible" :row-key="a=>a.id" :loading="loading" empty-text="没有匹配的账户">
          <template #select="{row}"><ZCheckbox :model-value="selectedIds.has(row.id)" :disabled="!canSelect(row) || busy" :aria-label="`选择 ${row.email || row.name}`" @change="checked=>selectOne(row.id,checked)" /></template>
          <template #identity="{row}"><div class="identity"><span class="avatar" aria-hidden="true">{{ (row.email || row.name || '?').slice(0,1).toUpperCase() }}</span><div><b :title="row.email || row.name">{{ row.email || row.name }}</b><small :title="row.id">{{ row.name }} · {{ row.provider }}</small></div></div></template>
          <template #plan="{row}"><span class="pill plan-pill" :style="planStyle(row.planType)" :title="row.planType || undefined">{{ row.planType || '未知' }}</span></template>
          <template #groups="{row}"><div class="tag-list"><span v-for="g in row.groups" :key="g.id" class="pill group-pill">{{ g.name }}</span><span v-if="!row.groups.length" class="cell-empty">未分组</span></div></template>
          <template #status="{row}">
            <div class="cell-stack account-state">
              <span class="pill dot account-status" :class="`tone-${accountTone(row)}`">{{ status(row) }}</span>
              <span v-if="showDuty" class="pill sm duty-badge" :class="`tone-${duties[dutyOf(row)].tone}`">
                <component :is="duties[dutyOf(row)].icon" :size="12" aria-hidden="true" />{{ duties[dutyOf(row)].label }}
              </span>
            </div>
          </template>
          <template #result="{row}">
            <span v-if="!row.supported" class="cell-empty">暂不支持此提供方</span>
            <div v-else-if="jobOf(row)" class="cell-stack">
              <div class="cell-line">
                <span class="pill dot" :class="[`tone-${verdictTone(shownVerdict(jobOf(row)!))}`, { pulse: active(jobOf(row)) }]">{{ verdict(shownVerdict(jobOf(row)!)) }}</span>
                <span v-if="keepLast(jobOf(row)!) && accountCategory(row)!=='other'" class="pill sm" :class="`tone-${verdictTone(accountCategory(row))}`" :title="`上次有效检测：${date(accountResults.get(row.id)?.finishedAt)}`">上次{{ accountCategory(row)==='degraded' ? '降智' : '未降智' }}</span>
                <span v-if="jobOf(row)!.cachedAt" class="pill sm tone-info" :title="`原检测时间：${date(jobOf(row)!.cachedAt)}`">旧版记录</span>
                <span v-else-if="jobOf(row)!.probeMode==='audio'" class="cand-inline"><AudioLines :size="14" />音频快检</span>
                <span v-else-if="jobOf(row)!.probeMode==='candy'" class="cand-inline tabular">{{ candyLabel(jobOf(row)!) }}</span>
                <span v-else-if="jobOf(row)!.prediction" class="cand-inline" :class="{ 'is-degraded': degradedModels.has(jobOf(row)!.prediction!) }" :title="`最高候选 ${jobOf(row)!.prediction} · ${jobOf(row)!.probability == null ? '仅排名' : percent(jobOf(row)!.probability)}`"><span class="mono">{{ jobOf(row)!.prediction }}</span><b class="tabular">{{ jobOf(row)!.probability == null ? '仅排名' : percent(jobOf(row)!.probability) }}</b></span>
              </div>
              <AccountTimeline compact :rows="visibleTrends.get(row.id) ?? []" :busy="busy" @open="openReport" @summary="id=>openHistory(row,id)" />
              <span v-if="detailText(jobOf(row)!)" class="cell-sub live-progress" :class="detailClass(jobOf(row)!)" role="status" :title="detailText(jobOf(row)!)">{{ detailText(jobOf(row)!) }}</span>
            </div>
            <span v-else class="cell-empty">尚未检测</span>
          </template>
          <template #protection="{row}">
            <button v-if="leases.has(row.id)" class="pill dot guard-badge" :class="paused(row.id) ? 'tone-danger' : leases.get(row.id)?.releasedAt ? 'tone-success' : 'tone-warning'" type="button" @click="detailId=row.id;detailOpen=true">
              {{ protectionLabel(leases.get(row.id)!,filterTime) }} <ChevronRight :size="12"/>
            </button>
            <span v-else class="cell-empty">{{ row.enabled ? '—' : '系统停用' }}</span>
          </template>
          <template #time="{row}">
            <div v-if="jobOf(row)" class="cell-stack">
              <time class="cell-time tabular" :title="date(jobOf(row)!.cachedAt || jobOf(row)!.finishedAt || jobOf(row)!.createdAt)">{{ when(jobOf(row)!.cachedAt || jobOf(row)!.finishedAt || jobOf(row)!.createdAt) }}</time>
              <span class="src-pill detection-source" :class="`src-${jobOf(row)!.source}`">{{ sourceLabel(jobOf(row)!.source, jobOf(row)!.triggerCode) }}</span>
            </div>
            <span v-else class="cell-empty">—</span>
          </template>
          <template #actions="{row}">
            <div class="row-actions">
              <ZButton size="small" :disabled="!canDetect(row) || busy" @click="openSubmit([row.id],paused(row.id))">{{ paused(row.id) ? '立即复检' : '检测' }}</ZButton>
              <ZButton v-if="paused(row.id)" size="small" :disabled="busy" @click="confirmRelease([row.id])">解除暂停</ZButton>
              <ZButton v-if="config?.normalGroupId && !paused(row.id)" size="small" :disabled="!canMoveGroup(row, config.normalGroupId)" :title="groupName(config.normalGroupId)" @click="moveAccountGroup(row, 'normal', config.normalGroupId)">移回正常</ZButton>
              <ZButton v-if="config?.targetGroupId && !paused(row.id)" size="small" :disabled="!canMoveGroup(row, config.targetGroupId)" :title="groupName(config.targetGroupId)" @click="moveAccountGroup(row, 'degraded', config.targetGroupId)">移入降智</ZButton>
              <ZButton v-if="jobOf(row)" size="small" variant="text" :disabled="busy" @click="openReport(jobOf(row)!.id)">报告</ZButton>
              <ZButton v-else size="small" variant="text" :disabled="busy" @click="openHistory(row)">历史</ZButton>
            </div>
          </template>
        </ZTable>
        <div class="list-footer"><ZPagination v-model:current-page="page" v-model:page-size="pageSize" :total="filtered.length" :page-sizes="[10,20,50,100]" /></div>
      </section>
    </template>

    <Settings v-if="tab==='settings' && config && banks" :key="settingsKey" v-model:section="settingsSection" :config="config" :revision="revision" :banks="banks" :keys="keys" :accounts="accounts" :groups="allGroups" :selected="selected" :next-due="nextDue" :schedule-error="scheduleError" :error-trigger="errorTrigger" :busy="busy" @save="save" @bank="bank" @error="error=$event" />

    <template v-if="tab==='history'">
      <section class="overview overview-history" aria-label="检测记录概览">
        <button type="button" class="ov-tile ov-filter tone-primary" :class="{ active: !historyVerdict }" :aria-pressed="!historyVerdict" :aria-label="`全部记录 ${jobs.length}`" @click="historyVerdict=''">
          <span class="ov-head"><span class="ov-icon"><ListChecks :size="15" /></span><span class="ov-label">全部记录</span></span>
          <span class="ov-value tabular">{{ jobs.length }}</span>
        </button>
        <button type="button" class="ov-tile ov-filter" :class="[{ active: historyVerdict==='degraded' }, historyCounts.degraded ? 'tone-danger' : '']" :aria-pressed="historyVerdict==='degraded'" :aria-label="`降智记录 ${historyCounts.degraded}`" @click="historyVerdict='degraded'">
          <span class="ov-head"><span class="ov-icon"><ShieldAlert :size="15" /></span><span class="ov-label">降智</span></span>
          <span class="ov-value tabular">{{ historyCounts.degraded }}</span>
        </button>
        <button type="button" class="ov-tile ov-filter tone-success" :class="{ active: historyVerdict==='no_match' }" :aria-pressed="historyVerdict==='no_match'" :aria-label="`未降智记录 ${historyCounts.no_match}`" @click="historyVerdict='no_match'">
          <span class="ov-head"><span class="ov-icon"><CircleCheck :size="15" /></span><span class="ov-label">未降智</span></span>
          <span class="ov-value tabular">{{ historyCounts.no_match }}</span>
        </button>
        <button type="button" class="ov-tile ov-filter" :class="{ active: historyVerdict==='other' }" :aria-pressed="historyVerdict==='other'" :aria-label="`其他记录 ${historyCounts.other}`" @click="historyVerdict='other'">
          <span class="ov-head"><span class="ov-icon"><CircleAlert :size="15" /></span><span class="ov-label" title="进行中、疑似、证据不足、失败或已取消">其他</span></span>
          <span class="ov-value tabular">{{ historyCounts.other }}</span>
        </button>
      </section>
      <section class="panel list-panel">
        <div class="list-toolbar">
          <div class="list-filters">
            <ZInput v-model="historySearch" class="list-search" placeholder="搜索账户名称或ID" clearable aria-label="搜索历史账户"><template #prefix><Search :size="15" /></template></ZInput>
            <ZSelect v-model="historyVerdict" class="list-filter" :options="resultOptions" aria-label="历史结论筛选" />
          </div>
          <div class="list-actions">
            <span class="list-hint">保留各轮结果及检测参数</span>
            <ZButton :disabled="busy" @click="action(refreshJobs)"><template #icon><RefreshCw :size="15" /></template>刷新</ZButton>
          </div>
        </div>
        <div class="selection-bar">
          <ZCheckbox :model-value="allHistory" :disabled="!historyCandidates.length || busy" :label="allHistory ? '取消全选' : `全选筛选结果（${historyCandidates.length}）`" @change="selectHistoryAll" />
          <span class="selection-count">已选 <b>{{ selectedHistory.length }}</b> 条 · 匹配 <b>{{ history.length }}</b> 条</span>
          <ZButton v-if="historySelected.length" size="small" variant="text" @click="historySelected=[]">清空选择</ZButton>
          <ZButton v-if="historyVerdict" size="small" variant="text" @click="historyVerdict=''">清除结论筛选</ZButton>
          <span class="selection-tail"><ZButton type="danger" size="small" :disabled="busy || !selectedHistory.length" @click="openDelete(selectedHistory.map(j=>j.id))">删除所选（{{ selectedHistory.length }}）</ZButton></span>
        </div>
        <ZTable class="history-table" :columns="historyColumns" :data="visibleHistory" :row-key="j=>j.id" empty-text="还没有检测记录">
          <template #select="{row}"><ZCheckbox :model-value="selectedHistoryIds.has(row.id)" :disabled="!historyDeletable(row) || busy" :aria-label="`选择 ${row.accountName} 的检测记录 ${date(row.createdAt)}`" @change="checked=>selectHistoryOne(row.id,checked)" /></template>
          <template #account="{row}"><div class="identity"><span class="avatar" aria-hidden="true">{{ (row.accountName || '?').slice(0,1).toUpperCase() }}</span><div><b :title="row.accountName">{{ row.accountName }}</b><small class="mono" :title="row.id">{{ row.accountId }}</small></div></div></template>
          <template #result="{row}">
            <div class="cell-stack">
              <span class="pill dot" :class="[`tone-${verdictTone(shownVerdict(row))}`, { pulse: active(row) }]">{{ verdict(shownVerdict(row)) }}</span>
              <span v-if="detailText(row)" class="cell-sub" :class="detailClass(row)" :title="detailText(row)">{{ detailText(row) }}</span>
            </div>
          </template>
          <template #model="{row}">
            <span v-if="row.cachedAt" class="pill sm tone-info" :title="date(row.cachedAt)">旧版记录</span>
            <span v-else-if="row.probeMode==='audio'" class="cand-inline"><AudioLines :size="14" />音频快检</span>
            <span v-else-if="row.probeMode==='candy'" class="tabular">{{ candyLabel(row) }}</span>
            <div v-else-if="row.prediction" class="cand" :class="{ 'is-degraded': degradedModels.has(row.prediction) }">
              <span class="cand-name mono" :title="row.prediction">{{ row.prediction }}</span>
              <span class="cand-meter"><span class="meter" aria-hidden="true"><i :style="{ width: `${(row.probability ?? 0) * 100}%` }" /></span><b class="tabular">{{ row.probability == null ? '仅排名' : percent(row.probability) }}</b></span>
            </div>
            <span v-else class="cell-empty">—</span>
          </template>
          <template #createdAt="{row}">
            <div class="cell-stack">
              <time class="cell-time tabular" :title="date(row.createdAt)">{{ when(row.createdAt) }}</time>
              <span class="src-pill detection-source" :class="`src-${row.source}`">{{ sourceLabel(row.source, row.triggerCode) }}</span>
            </div>
          </template>
          <template #actions="{row}"><div class="row-actions"><ZButton size="small" variant="text" :disabled="busy" @click="openReport(row.id)">报告</ZButton><ZButton v-if="active(row)" size="small" variant="text" :disabled="busy" @click="cancel(row.id)">取消</ZButton><ZButton v-else size="small" variant="text" :disabled="busy || !historyDeletable(row)" @click="remove(row.id)">删除</ZButton></div></template>
        </ZTable>
        <div class="list-footer"><ZPagination v-model:current-page="historyPage" v-model:page-size="historySize" :total="history.length" :page-sizes="[10,20,50,100]" /></div>
      </section>
    </template>

    <ZDialog v-model="moveOpen" title="移入指定分组" width="34rem" :close-on-click-modal="!busy">
      <div class="dlg">
        <div class="dlg-lead">已选 <b>{{ moveRows.length }}</b> 个账户<span v-if="moveHiddenCount">，其中 {{ moveHiddenCount }} 个不在当前页</span></div>
        <div class="dlg-accounts">
          <span v-for="row in moveRows.slice(0,6)" :key="row.id" class="pill group-pill">{{ row.email || row.name || row.id }}</span>
          <span v-if="moveRows.length>6" class="pill tone-neutral">另 {{ moveRows.length-6 }} 个</span>
        </div>
        <ZSelect v-model="moveTarget" :options="moveOptions" :disabled="busy" filterable placeholder="搜索或选择目标分组" aria-label="批量移组目标分组" />
        <div class="notice tone-warning"><TriangleAlert :size="15" aria-hidden="true" /><span>移入后将<b>替换原有全部分组</b>，不改变账户启用状态或降智保护。正在检测或处理中的账户将跳过。</span></div>
        <div v-if="moveError" class="notice tone-danger" role="alert"><CircleAlert :size="15" aria-hidden="true" /><span>{{ moveError }}</span></div>
      </div>
      <template #footer>
        <ZButton :disabled="busy" @click="moveOpen=false">取消</ZButton>
        <ZButton type="primary" :loading="busy" :disabled="!moveTarget || busy" @click="moveSelected">确认移入</ZButton>
      </template>
    </ZDialog>
    <ZDialog v-model="detailOpen" title="调度保护详情" width="34rem">
      <div v-if="detailLease" class="dlg">
        <div class="dlg-lead">{{ detailAccount?.email || detailAccount?.name || detailId }} · {{ protectionLabel(detailLease,filterTime) }}</div>
        <dl class="dlg-facts">
          <div v-if="showDuty && detailAccount"><dt>当前排班</dt><dd>{{ duties[dutyOf(detailAccount)].label }}</dd></div>
          <div><dt>暂停原因</dt><dd>确认降智 · {{ sourceLabel(detailLease.source) }}</dd></div>
          <div><dt>首次暂停</dt><dd>{{ date(detailLease.firstPausedAt) }}</dd></div>
          <div><dt>解除策略</dt><dd>{{ detailLease.requireRecovery ? '确认恢复后解除' : '超时自动解除' }}</dd></div>
          <div v-if="!detailLease.requireRecovery"><dt>暂停到期</dt><dd>{{ date(detailLease.pausedUntil) }}</dd></div>
          <div><dt>{{ detailLease.requireRecovery ? '持续暂停提醒' : '连续上限' }}</dt><dd>{{ date(detailLease.maxPausedUntil) }}</dd></div>
          <div v-if="paused(detailId)"><dt>恢复检测方式</dt><dd>{{ recoveryLabel }}</dd></div>
          <div><dt>下次复检</dt><dd>{{ detailNext }}</dd></div>
          <div><dt>累计次数</dt><dd>复检 {{ detailLease.recheckCount }} · 续期 {{ detailLease.renewCount }}</dd></div>
        </dl>
        <strong>近期保护记录</strong>
        <dl class="dlg-facts">
          <div v-if="!detailLease.releasedAt && !paused(detailId)"><dt>{{ date(detailLease.pausedUntil) }}</dt><dd>到期解除，未确认恢复</dd></div>
          <div v-for="(e,i) in [...detailLease.events].reverse()" :key="i"><dt>{{ date(e.at) }}</dt><dd>{{ protectionActions[e.action] }}</dd></div>
        </dl>
      </div>
      <template #footer>
        <ZButton v-if="detailAccount && paused(detailId)" :disabled="busy || !canDetect(detailAccount)" @click="openSubmit([detailId],true)">立即复检</ZButton>
        <ZButton v-if="detailLease && jobById.has(detailLease.lastJobId)" @click="detailOpen=false;openReport(detailLease.lastJobId)">查看报告</ZButton>
        <ZButton v-if="paused(detailId)" :disabled="busy" @click="confirmRelease([detailId])">解除暂停</ZButton>
      </template>
    </ZDialog>
    <ZDialog v-model="releaseOpen" title="解除降智保护" width="30rem">
      <div class="dlg">确认解除 {{ Object.keys(releaseVersions).length }} 个账户的暂停？即使尚未确认恢复，它们也将重新参与宿主选号。不会修改系统停用、冷却或分组。</div>
      <template #footer><ZButton :disabled="busy" @click="releaseOpen=false">取消</ZButton><ZButton type="primary" :loading="busy" @click="release">确认解除</ZButton></template>
    </ZDialog>
    <ZDialog v-model="confirmOpen" :title="audioCheck ? '音频快检（实验）' : onlyRecovery ? '立即恢复复检' : '开始账户检测'" width="34rem" :close-on-click-modal="!busy">
      <div class="dlg">
        <div class="dlg-summary">
          <div class="dlg-count"><b class="tabular">{{ confirmIds.length }}</b><span>个账户</span></div>
          <dl class="dlg-facts">
            <div><dt>请求模型</dt><dd class="mono">{{ audioCheck || (allRecovery ? recoveryMode : config?.probeMode)==='audio' ? 'gpt-6.3-astra' : config?.requestModel || '—' }}</dd></div>
            <div><dt>计量 Key</dt><dd>{{ keyName }}</dd></div>
          </dl>
        </div>
        <div v-if="confirmAccounts.length" class="dlg-accounts"><span v-for="(name,i) in confirmAccounts.slice(0,6)" :key="i" class="pill group-pill">{{ name }}</span><span v-if="confirmAccounts.length > 6" class="pill tone-neutral">另 {{ confirmAccounts.length - 6 }} 个</span></div>
        <template v-if="audioCheck">
          <ul class="dlg-notes">
            <li>每个账户发送一次 0.5 秒合成音频，串行执行，不重试。最多 {{ confirmIds.length }} 次请求。</li>
            <li v-if="chosen.length>confirmIds.length">已排除 {{ chosen.length-confirmIds.length }} 个非当班、班次达限、暂停或忙碌账户。</li>
            <li>上游明确拒绝音频输入，直接判为降智。其他异常不判降智。</li>
            <li>音频已接受不代表模型身份已验证。本次不自动停用、移组或暂停账户。</li>
          </ul>
        </template>
        <template v-else>
          <ul class="dlg-notes">
            <li v-if="recoveryCount">{{ recoveryCount }} 个暂停账户按「{{ recoveryLabel }}」复检。<template v-if="recoveryMode==='audio'">每个账户仅请求一次 gpt-6.3-astra，完整接受音频视为复检通过。</template></li>
            <li v-if="(allRecovery ? recoveryMode : config?.probeMode)==='audio_fingerprint'">已开启音频预检：先请求一次 gpt-6.3-astra，完整接受音频后立即检测指纹。明确不支持音频直接判降智，其他异常无法判断。</li>
            <li v-if="(allRecovery ? recoveryMode : config?.probeMode)==='audio'">音频快检只发一次请求，不重试。完整接受音频视为通过，明确不支持音频判为降智，其他异常无法判断。</li>
            <li v-else-if="(allRecovery ? recoveryMode : config?.probeMode)==='candy'">糖果题快检 · 每轮 1 题，回答 21 通过，连续答错 {{ config?.confirmationRounds }} 轮确认降智。非数字或请求失败最多重试 {{ retriesFor(config) }} 次。</li>
            <li v-else>每轮 {{ config?.challengesPerRound ?? 1 }} 个挑战，每个挑战失败后最多重试 {{ retriesFor(config) }} 次。</li>
            <li>提交后立即请求执行，离开页面后后台会继续处理排队任务。</li>
          </ul>
          <div v-if="config?.protection?.enabled || onlyRecovery" class="notice tone-warning"><ShieldAlert :size="15"/><span>{{ onlyRecovery ? '复检通过后按账户的解除策略处理。' : '确认降智后暂停调度。已暂停的账户转为恢复复检。' }}</span></div>
          <div v-if="config?.autoDisable && !onlyRecovery" class="notice tone-warning"><TriangleAlert :size="15" aria-hidden="true" /><span>已开启：确认降智后自动关闭该账户调度。</span></div>
          <div v-if="config?.autoMoveGroup && !onlyRecovery" class="notice tone-warning"><TriangleAlert :size="15" aria-hidden="true" /><span>已开启：确认降智后移入 {{ allGroups.find(g=>g.id===config?.targetGroupId)?.name || config?.targetGroupId }}，替换原有分组。</span></div>
        </template>
        <div v-if="error" class="notice tone-danger"><CircleAlert :size="15" aria-hidden="true" /><span>{{ error }}</span></div>
      </div>
      <template #footer><ZButton :disabled="busy" @click="confirmOpen=false">取消</ZButton><ZButton type="primary" :loading="busy" @click="submit">{{ audioCheck ? '开始音频快检' : '加入检测队列' }}</ZButton></template>
    </ZDialog>

    <ZDialog v-model="deleteOpen" title="删除检测历史" width="32rem" :close-on-click-modal="!busy">
      <div class="dlg">
        <div class="dlg-lead">确定删除已选的 <b class="tabular">{{ deleteIds.length }}</b> 条检测记录？</div>
        <ul class="dlg-notes"><li>只删除历史与报告，不会恢复已停用账户，也不会改变账户分组或调度状态。</li><li>正在执行或等待关闭调度、移组的记录不会被删除。</li></ul>
      </div>
      <template #footer><ZButton :disabled="busy" @click="deleteOpen=false">取消</ZButton><ZButton type="danger" :loading="busy" @click="removeSelected">删除 {{ deleteIds.length }} 条</ZButton></template>
    </ZDialog>

    <ZDialog v-model="archiveOnly" title="账户检测历史" width="54rem">
      <p class="help">{{ archiveName }}</p>
      <AccountTimeline v-if="archiveRows.length" :rows="archiveRows" :focus="archiveFocus" :busy="busy" @open="openReport" />
      <p v-else class="help">暂无保留的检测记录</p>
    </ZDialog>
    <ZDialog v-model="reportOpen" title="检测报告" width="60rem">
      <div v-if="report" class="rpt">
        <section v-show="!previewSummary" class="rpt-summary">
          <div class="rpt-who">
            <span class="avatar" aria-hidden="true">{{ (report.accountName || '?').slice(0,1).toUpperCase() }}</span>
            <div class="rpt-who-text">
              <b>{{ report.accountName }}</b>
              <span class="rpt-who-meta"><span class="src-pill" :class="`src-${report.source || 'manual'}`">{{ sourceLabel(report.source, report.trigger?.code) }}</span><span class="mono" :title="report.id">{{ report.accountId }}</span></span>
            </div>
            <ZButton size="small" :disabled="busy" @click="openReport(report.id)"><template #icon><RefreshCw :size="14" /></template>刷新报告</ZButton>
          </div>
          <div class="rpt-verdict" :class="`tone-${verdictTone(shownVerdict(report))}`">
            <div class="rpt-verdict-main">
              <span class="rpt-caption">检测结论</span>
              <span class="pill dot lg" :class="[`tone-${verdictTone(shownVerdict(report))}`, { pulse: isActive(report.status) }]">{{ verdict(shownVerdict(report)) }}</span>
            </div>
            <div v-if="reportTop" class="rpt-metric">
              <span class="rpt-caption">最高候选</span>
              <strong class="mono" :class="{ 'text-danger': reportDegraded.has(reportTop.model) }">{{ reportTop.label }}</strong>
            </div>
            <div v-if="reportTop" class="rpt-metric">
              <span class="rpt-caption">置信度</span>
              <strong class="tabular" :title="reportTop.probability == null ? '每轮少于 3 个有效回答，lm-detector 只给排名' : '参考库内封闭集合校准概率'">{{ reportTop.probability == null ? '仅排名' : percent(reportTop.probability) }}</strong>
            </div>
            <div v-if="detailText(report)" class="rpt-status" :class="detailClass(report)" role="status" aria-live="polite">{{ detailText(report) }}</div>
          </div>
          <dl class="rpt-facts">
            <template v-if="report.protectionWindow">
              <div><dt>首次暂停</dt><dd>{{ date(report.protectionWindow.firstPausedAt) }}</dd></div>
              <div v-if="report.protectionWindow.requireRecovery"><dt>解除策略</dt><dd>确认恢复后解除</dd></div>
              <div v-else><dt>当时截止时间</dt><dd>{{ date(report.protectionWindow.pausedUntil) }}</dd></div>
              <div v-if="report.protectionWindow.nextCheckAt"><dt>当时计划复检</dt><dd>{{ date(report.protectionWindow.nextCheckAt) }}</dd></div>
            </template>
            <div v-if="report.protectionAction"><dt>调度保护</dt><dd>{{ protectionActions[report.protectionAction] }}</dd></div>
            <div><dt>请求模型</dt><dd class="mono" :title="report.config.requestModel">{{ report.config.requestModel }}</dd></div>
            <div><dt>检测轮次</dt><dd class="tabular">{{ report.rounds.length }} 轮</dd></div>
            <div><dt>采样尝试</dt><dd class="tabular">{{ report.attempts.length }} 次</dd></div>
            <div v-if="hybridReport"><dt>音频预检 · A1</dt><dd>{{ !report.attempts.length ? '暂无结果' : report.attempts[0]?.diagnostics?.kind==='audio_unsupported' ? '不支持音频' : report.attempts[0]?.error ? '无法判断' : '已通过' }}</dd></div>
            <div v-if="audioReport"><dt>检测方式</dt><dd>音频快检 · A1</dd></div>
            <div v-else-if="candyReport"><dt>检测方式</dt><dd>糖果题快检</dd></div>
            <div v-else><dt>指纹库</dt><dd class="mono" :title="report.bankHash || undefined">{{ report.bankCommit?.slice(0,12) || '—' }}</dd></div>
            <div><dt>{{ report.finishedAt ? '完成时间' : '创建时间' }}</dt><dd class="tabular" :title="when(report.finishedAt || report.createdAt)">{{ date(report.finishedAt || report.createdAt) }}</dd></div>
          </dl>
        </section>

        <p v-if="archiveError" class="help text-warning">{{ archiveError }}</p>
        <strong v-if="previewSummary">{{ report.accountName }} · 历史摘要</strong>
        <AccountTimeline :key="report.accountId" :rows="reportRows" :current="report.id" :busy="busy" @preview="previewSummary=$event" @open="openReport" />
        <template v-if="!previewSummary">

        <section v-if="report.trigger" class="rpt-trigger" aria-label="触发来源">
          <div class="rpt-trigger-head"><Zap :size="15" aria-hidden="true" /><b>触发来源</b><span class="pill tone-warning trigger-code">{{ typeof report.trigger.code === 'number' ? `HTTP ${report.trigger.code}` : report.trigger.code }}</span><span class="rpt-trigger-time" :title="date(report.trigger.observedAt)">{{ when(report.trigger.observedAt) }}观察到</span></div>
          <dl class="rpt-kv">
            <div v-if="report.triggerGroupVerified"><dt>检测前已移入</dt><dd>{{ groupName(report.config.triggerPendingGroupId) }}</dd></div>
            <div v-if="report.verdict==='no_match' && report.groupState==='moved'"><dt>已移回</dt><dd>{{ groupName(report.config.normalGroupId) }}</dd></div>
            <div><dt>请求 ID</dt><dd class="mono selectable">{{ report.trigger.requestId || '—' }}</dd></div>
            <div v-if="report.trigger.message"><dt>错误信息</dt><dd>{{ report.trigger.message }}</dd></div>
          </dl>
        </section>

        <div v-if="report.disableState==='failed'" class="notice tone-danger rpt-action"><CircleAlert :size="16" aria-hidden="true" /><span>关闭调度操作失败：{{ report.disableError || '请检查宿主状态' }}</span><ZButton size="small" :disabled="busy" @click="retryDisable(report.id)"><template #icon><RotateCcw :size="13" /></template>重试关闭调度</ZButton></div>
        <div v-if="report.groupState==='failed'" class="notice tone-danger rpt-action"><CircleAlert :size="16" aria-hidden="true" /><span>移组操作失败：{{ report.groupError || '请检查宿主状态' }}</span><ZButton size="small" :disabled="busy" @click="retryGroup(report.id)"><template #icon><RotateCcw :size="13" /></template>重试移入分组</ZButton></div>

        <section v-if="report.cachedAt" class="rpt-section">
          <div class="rpt-section-head"><h3>旧版记录</h3><span class="help">原检测时间：{{ date(report.cachedAt) }}</span></div>
          <p class="help">旧版本沿用了历史结果，没有发起模型请求。本条不计入未降智统计，请重新检测以确认当前状态。</p>
        </section>
        <section v-else-if="audioReport" class="rpt-section">
          <div class="rpt-section-head"><h3>音频快检</h3><span class="help">A1 · 0.5 秒合成 WAV · 单次判定</span></div>
          <p v-if="report.verdict==='degraded'" class="help">上游返回 400 · invalid_value · input：Audio input is not supported by this model.</p>
          <p class="help">这里只检测音频输入能力，不识别实际模型。{{ report.source==='recovery' ? '完整接受音频视为复检通过，按保护策略处理。' : report.globalAudio ? '全局检测按降智处理设置执行。' : '不自动处理账户。' }}</p>
        </section>
        <section v-else-if="candyReport" class="rpt-section">
          <div class="rpt-section-head">
            <h3>糖果题快检</h3>
            <span class="help">标准答案 21 · 连续答错 {{ report.config.confirmationRounds }} 轮确认降智</span>
          </div>
          <ol v-if="report.rounds.length" class="attempt-list">
            <li v-for="r in report.rounds" :key="r.number" class="attempt">
              <span class="pill dot" :class="`tone-${verdictTone(r.verdict)}`">{{ verdict(r.verdict) }}</span>
              <span class="tabular">第 {{ r.number }} 轮 · 实际回答 <b>{{ r.answer }}</b></span>
              <time class="help tabular">{{ date(r.finishedAt) }}</time>
            </li>
          </ol>
          <div v-else class="rpt-empty">尚未收到有效的数字回答。</div>
        </section>
        <section v-else class="rpt-section">
          <div class="rpt-section-head">
            <h3>{{ currentRound && !currentRound.score ? '旧版检测记录' : rankingOnly ? '模型排名' : '模型概率' }}</h3>
            <span v-if="currentRound?.score" class="rpt-families"><span v-for="f in currentRound.score.families" :key="f.family" class="pill tone-neutral">{{ f.display_name }} <b class="tabular">{{ percent(f.probability) }}</b></span></span>
            <ZSelect v-if="report.rounds.length" v-model="roundIndex" class="rpt-round" :options="report.rounds.map((r,i)=>({value:i,label:`第${r.number}轮 · ${verdict(r.verdict)} · ${date(r.finishedAt)}`}))" aria-label="报告轮次" />
          </div>
          <template v-if="currentRound?.score">
            <div class="prob-list">
              <div v-for="(r,i) in shownResults" :key="r.model" class="prob-row" :class="{ top: i===0, degraded: reportDegraded.has(r.model) }">
                <span class="prob-name"><span class="mono" :title="r.model">{{ r.label }}</span><span v-if="reportDegraded.has(r.model)" class="pill sm tone-danger">降智模型</span></span>
                <span class="prob-bar" aria-hidden="true"><i :style="{ width: `${barWidth(r)}%` }" /><s v-if="reportDegraded.has(r.model) && thresholdShown && !rankingOnly" :style="{ left: `${report.config.degradedPercent}%` }" /></span>
                <b class="prob-value tabular">{{ r.probability != null ? percent(r.probability) : (r.score ?? 0).toFixed(2) }}</b>
              </div>
            </div>
            <div class="prob-foot">
              <span class="help">标红为配置的降智模型<template v-if="rankingOnly">；本轮少于 3 个有效回答，显示 lm-detector 排名分（{{ currentRound.score.reason || '无校准置信度' }}）</template><template v-else-if="thresholdShown">，竖线为降智判定阈值 {{ report.config.degradedPercent }}%</template>。</span>
              <button v-if="hiddenModels > 0" type="button" class="link-button" :aria-expanded="showAllModels" @click="showAllModels=!showAllModels">{{ showAllModels ? '收起' : `显示全部 ${sortedResults.length} 个模型` }}</button>
            </div>
          </template>
          <div v-else-if="currentRound" class="rpt-empty">此轮没有模型指纹评分，请重新检测以获取当前结果。</div>
          <div v-else class="rpt-empty">尚无完整轮次结果。</div>
        </section>

        <div class="rpt-folds">
          <details class="rpt-fold">
            <summary><ChevronRight :size="15" class="fold-caret" aria-hidden="true" /><ScrollText :size="15" aria-hidden="true" /><span>配置快照与版本</span><span class="fold-meta mono">{{ report.bankCommit?.slice(0,7) }}</span></summary>
            <div class="fold-body">
              <dl class="rpt-kv grid">
                <div v-for="[k,v] in snapshot" :key="k"><dt>{{ k }}</dt><dd :class="{ mono: /模型|提交/.test(k) }">{{ v }}</dd></div>
              </dl>
              <details class="rpt-json"><summary>原始 JSON</summary><pre>{{ JSON.stringify({config:report.config,bankHash:report.bankHash,bankCommit:report.bankCommit,engineCommit:report.engineCommit},null,2) }}</pre></details>
            </div>
          </details>
          <details class="rpt-fold" :open="report.status === 'failed'">
            <summary><ChevronRight :size="15" class="fold-caret" aria-hidden="true" /><ListChecks :size="15" aria-hidden="true" /><span>请求记录（{{ report.attempts.length }}）</span><span v-if="report.attempts.some(a=>a.error)" class="fold-meta text-danger">失败 {{ report.attempts.filter(a=>a.error).length }} 次</span></summary>
            <ol class="attempt-list fold-body">
              <li v-for="(a,i) in report.attempts" :key="i" class="attempt" :class="{ failed: !!a.error }">
                <span class="attempt-icon"><CircleAlert v-if="a.error" :size="15" /><CircleCheck v-else :size="15" /></span>
                <div class="attempt-main">
                  <div class="attempt-line"><span class="attempt-result">{{ a.error || (hybridReport && i===0 ? (a.diagnostics?.kind==='audio_unsupported' ? '音频预检：不支持音频' : '音频预检通过') : audioReport ? (report.verdict==='degraded' ? '上游不支持音频输入' : '音频已接受') : candyReport ? '已收到数字回答' : report.config.reasoningEffort === 'disabled' ? '旧版请求记录' : a.diagnostics?.partial ? '已接纳部分结果（样本校验通过）' : '有效样本') }}</span><time class="tabular">{{ date(a.at) }}</time></div>
                  <div v-if="a.diagnostics?.failure" class="attempt-meta">
                    <span v-if="a.diagnostics.failure.classification">失败分类 · <code>{{ a.diagnostics.failure.classification }}</code></span>
                    <span v-if="a.diagnostics.failure.code">错误码 · <code>{{ a.diagnostics.failure.code }}</code></span>
                    <span v-if="a.diagnostics.failure.httpStatus != null">HTTP · {{ a.diagnostics.failure.httpStatus }}</span>
                    <span v-if="a.diagnostics.failure.retryAfterMs != null">上游重试等待 · {{ retryWait(a.diagnostics.failure.retryAfterMs) }}</span>
                  </div>
                  <div class="attempt-meta"><code class="mono selectable">{{ a.requestId || '未取得请求ID' }}</code><span v-if="a.diagnostics">{{ diagText(a.diagnostics) }}</span></div>
                </div>
              </li>
            </ol>
          </details>
        </div>
        </template>
      </div>
    </ZDialog>
  </main>
</template>
