<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ChevronLeft, ChevronRight, History } from '@lucide/vue'
import { active, date, percent, verdict } from '../api'
import { protectionActions } from '../protection'
import type { Job } from '../types'

// Ordered newest first. Use only the loaded summary index, never fetch a report per row.
const props = defineProps<{ rows: Job[]; current?: string; focus?:string; busy: boolean; compact?: boolean }>()
const emit = defineEmits<{ open: [id: string]; summary:[id:string]; preview: [active:boolean] }>()
const expanded = ref(false)
const recent = computed(() => props.rows.slice(0,10).reverse())
const selectedSummary=ref<Job | undefined>(props.rows.find(j=>j.summaryOnly && j.id===props.focus))
const selectedId=computed(()=>selectedSummary.value?.id ?? props.current)
const index = computed(() => props.rows.findIndex(j=>j.id===selectedId.value))
const visible = computed(() => {
  if (expanded.value) return props.rows
  const start = Math.max(0,Math.min(index.value-2,props.rows.length-5))
  return props.rows.slice(start,start+5)
})
const result = (j: Job) => j.cachedAt ? 'not_measured' : j.status==='completed' ? j.verdict : j.status
function tone(j:Job) {
  if (active(j)) return 'info'
  switch(result(j)) {
    case 'audio_accepted': case 'no_match': return 'success'
    case 'degraded': return 'danger'
    case 'cancelled': case 'interrupted': case 'not_measured': return 'neutral'
    default: return 'warning'
  }
}
const counts=computed(()=>{
  const c={accepted:0,success:0,danger:0,warning:0,neutral:0,info:0,failed:0}
  for (const j of recent.value) { if(result(j)==='audio_accepted') c.accepted++; else c[tone(j)]++; if(j.status==='failed') c.failed++ }
  return c
})
function evidence(j:Job) {
  if(j.cachedAt) return '—'
  if(j.probeMode==='audio') return j.verdict==='degraded' ? '音频快检 · 不支持音频' : '音频快检'
  if(j.probeMode==='candy') return j.answer==null ? '—' : `回答 ${j.answer}`
  return j.prediction ? `${j.prediction} · ${j.probability==null?'仅排名':percent(j.probability)}` : '—'
}
const source = (j:Job) => ({recovery:'恢复复检',manual:'手动',schedule:'定时',error_code:'日志触发'}[j.source] || j.source)
const timestamp=(j:Job)=>j.finishedAt || j.createdAt
const shortTime=(j:Job)=>{
  const d=new Date(timestamp(j)), pad=(n:number)=>String(n).padStart(2,'0')
  return `${pad(d.getMonth()+1)}/${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}
const duration=(j:Job)=>j.requestMs==null || j.cachedAt ? '—' : j.requestMs<1000 ? `${j.requestMs} ms` : `${(j.requestMs/1000).toFixed(1)} 秒`
const hint=(j:Job)=>[date(timestamp(j)),source(j),verdict(result(j)),evidence(j),duration(j)].filter(x=>x!=='—').join(' · ')
function select(j?:Job){
  if(!j || props.busy) return
  if(props.compact && j.summaryOnly){emit('summary',j.id); return}
  selectedSummary.value=j.summaryOnly ? j : undefined
  emit('preview',!!j.summaryOnly)
  if(!j.summaryOnly && j.id!==props.current) emit('open',j.id)
}
const list=ref<HTMLElement>()
watch([index,expanded],()=>{
  const el=list.value, selected=el?.querySelector<HTMLElement>('[aria-current="true"]')
  if(!el || !selected) return
  const top=selected.offsetTop, bottom=top+selected.offsetHeight
  if(top<el.scrollTop || bottom>el.scrollTop+el.clientHeight) el.scrollTop=top-(el.clientHeight-selected.offsetHeight)/2
},{flush:'post'})
</script>

<template>
  <div v-if="rows.length" :class="compact?'track-mini':'timeline'" :aria-label="compact?'近期检测趋势':'该账户检测历史'" role="group">
    <div v-if="!compact" class="tl-head">
      <strong><History :size="16"/>该账户检测历史 <small>{{ rows.length }} 条</small></strong>
      <div class="tl-nav">
        <button type="button" :disabled="busy || index<0 || index>=rows.length-1" @click="select(rows[index+1])"><ChevronLeft :size="14"/>上一次</button>
        <span class="tabular" aria-live="polite">{{ index<0?'—':rows.length-index }} / {{ rows.length }}</span>
        <button type="button" :disabled="busy || index<=0" @click="select(rows[index-1])">下一次<ChevronRight :size="14"/></button>
        <button type="button" :disabled="busy || index===0" @click="select(rows[0])">最新</button>
      </div>
    </div>
    <div class="tl-line">
      <span v-if="!compact">近 {{ recent.length }} 条</span>
      <div class="track" aria-label="从较早到最新">
        <button v-for="j in recent" :key="j.id" type="button" :class="tone(j)" :aria-label="hint(j)" :title="hint(j)" :disabled="busy" :aria-current="j.id===current ? 'true':undefined" @click.stop="select(j)"></button>
      </div>
      <template v-if="!compact">
        <span>→ 最新</span>
        <div class="tl-counts"><span>未降智 {{ counts.success }}</span><span v-if="counts.accepted">音频已接受 {{ counts.accepted }}</span><span>降智 {{ counts.danger }}</span><span>失败 {{ counts.failed }}</span><span v-if="counts.warning>counts.failed">待确认 {{ counts.warning-counts.failed }}</span><span v-if="counts.info">进行中 {{ counts.info }}</span><span v-if="counts.neutral">其他 {{ counts.neutral }}</span></div>
      </template>
    </div>
    <template v-if="!compact">
      <div class="tl-grid tl-labels"><span>检测时间</span><span>来源</span><span>结果</span><span>回答 / 指纹结果</span><span title="本次任务各次请求耗时之和，不含排队和重试间隔">请求耗时</span></div>
      <div ref="list" class="tl-list">
        <button v-for="j in visible" :key="j.id" type="button" class="tl-grid tl-row" :aria-current="selectedId===j.id?'true':undefined" :disabled="busy" @click="select(j)">
          <time :title="date(timestamp(j))" class="tabular">{{ shortTime(j) }}</time>
          <span>{{ source(j) }}<small v-if="j.summaryOnly"> · 摘要</small></span>
          <span class="pill sm dot" :class="`tone-${tone(j)}`">{{ verdict(result(j)) }}</span>
          <span class="tl-answer">{{ evidence(j) }}</span>
          <span class="tabular">{{ duration(j) }}</span>
        </button>
      </div>
      <div v-if="selectedSummary" class="tl-summary" role="status">
        <strong>历史摘要 · {{ date(timestamp(selectedSummary)) }}</strong>
        <span>{{ source(selectedSummary) }} · {{ verdict(result(selectedSummary)) }} · {{ evidence(selectedSummary) }} · {{ duration(selectedSummary) }}</span>
        <span v-if="selectedSummary.protectionAction">调度保护：{{ protectionActions[selectedSummary.protectionAction] }}</span>
        <span v-if="selectedSummary.message">{{ selectedSummary.message }}</span>
        <span v-if="selectedSummary.failure">{{ [selectedSummary.failure.classification,selectedSummary.failure.code,selectedSummary.failure.httpStatus].filter(Boolean).join(' · ') }}</span>
        <small>此条仅保留摘要，没有完整请求记录。</small>
        <button v-if="current" type="button" class="tl-more" @click="select(rows.find(j=>j.id===current))">返回当前报告</button>
      </div>
      <button v-if="rows.length>5" type="button" class="tl-more" :aria-expanded="expanded" @click="expanded=!expanded">{{ expanded?'收起历史':`展开全部 ${rows.length} 条` }}</button>
    </template>
  </div>
</template>

<style scoped>
.tl-summary{display:grid;gap:5px;padding:12px 16px;background:var(--z-color-fill,#8080800d);overflow-wrap:anywhere}
.timeline{border:1px solid var(--z-color-border,#d8e0ea);border-radius:var(--z-border-radius-lg,12px);overflow:hidden;color:var(--z-color-text,#0e1726);font-size:13px}
.tl-head,.tl-head strong,.tl-nav,.tl-line,.tl-counts,.track,.tl-nav button{display:flex;align-items:center;gap:8px}
.tl-head,.tl-line,.tl-counts{flex-wrap:wrap}
.tl-head{padding:10px 16px 2px;justify-content:space-between}
.tl-head strong{font-size:14px;font-weight:600}
.tl-head small,.tl-line,.tl-nav,.tl-labels{font-weight:400;color:var(--z-color-text-secondary,#535b67);font-size:12px}
button{font:inherit;color:inherit;background:transparent;padding:0;border:0;cursor:pointer}
button:disabled{cursor:default}
button:focus-visible{outline:2px solid var(--accent,#3478ec);outline-offset:-2px}
.tl-nav button,.tl-more{color:var(--z-color-primary-text,#2552c2);min-height:30px;gap:2px}
.tl-nav button:disabled{color:inherit;opacity:.55}
.tl-line{padding:5px 16px 10px}
.tl-counts{margin-left:auto;gap:12px}
.track{gap:0;max-width:100%}
.track button{width:22px;height:24px;display:grid;place-items:center;border-radius:4px;--mark:var(--z-color-text-quaternary,#aeb8c7)}
.track button::before{content:'';width:calc(100% - 3px);height:12px;background:var(--mark);border-radius:3px}
.track .success{--mark:var(--z-color-success,#12b981)}.track .danger{--mark:var(--z-color-error,#ef4444)}.track .info{--mark:var(--z-color-primary,#5983f4)}.track .warning{--mark:var(--z-color-warning,#f59e0b)}
.track button[aria-current],.track button:hover{box-shadow:inset 0 0 0 1px var(--z-color-text-secondary,#535b67)}
.track-mini{max-width:100%}.track-mini .tl-line{padding:0}.track-mini button{width:16px;height:16px}.track-mini button::before{height:8px;border-radius:2px}
.tl-list{position:relative;max-height:320px;overflow:auto;overscroll-behavior:contain}
.tl-grid{box-sizing:border-box;display:grid;grid-template-columns:118px 72px 94px minmax(0,1fr) 76px;align-items:center;gap:8px;padding:7px 16px;width:100%;text-align:left}
.tl-grid>:last-child{text-align:right}.tl-grid .pill{justify-self:start}.tl-answer{overflow-wrap:anywhere}
.tl-labels,.tl-row:hover,.tl-more:hover{background:var(--z-color-fill-quaternary,#f6f8fb)}
.tl-row,.tl-more{border-top:1px solid var(--z-color-border-secondary,#e2e8f0)}
.tl-row[aria-current]{background:color-mix(in srgb,var(--accent,#3478ec) 9%,transparent);box-shadow:inset 3px 0 var(--accent,#3478ec)}
.tl-more{display:block;width:100%;font-size:12px}
@media(max-width:760px){.tl-labels{display:none}.tl-grid{grid-template-columns:minmax(0,1fr) auto auto;gap:6px;padding:10px;font-size:12px}.tl-answer{grid-column:1/3}.tl-head,.tl-line{padding-inline:10px}.tl-counts{margin:0}.tl-head strong{width:100%}.track button{width:18px}.track-mini button{width:20px;height:24px}.tl-nav button,.tl-more{min-height:38px}}
</style>
