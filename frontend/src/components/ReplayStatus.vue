<script setup lang="ts">
import { computed, ref } from 'vue'
import { ZButton } from '@codex-proxy/ui/button'
import { date, request } from '../api'
import type { Account } from '../types'

interface Replay {
  protocol: string
  at: number
  delayMs: number
  origin: string
  receiver: string | null
  exact: boolean
  rewriteCount: number
  decision: string
  outcome: 'success' | 'overloaded' | 'blocked' | 'other'
}
interface Snapshot {
  tracked: number
  skipped: number
  overloaded: number
  unlinked: number
  recovered: number
  discarded: number
  skipReasons: Record<string, number>
  sessionSources: Record<string, number>
  protocols: Record<string, number>
  matched: number
  blocked: number
  rewritten: number
  attemptMatches: number
  attemptRewrites: number
  events: Replay[]
}
const props = defineProps<{ accounts: Account[] }>()
const names = computed(() => new Map(props.accounts.map(a => [a.id, a.email || a.name || a.id])))
const labels = { success: '成功', overloaded: '再次过载', blocked: '本地拦截', other: '其他' }
const status = ref<Snapshot>()
const reasons: Record<string, string> = {
  noBody: '未收到正文', protocol: '不支持的协议', transport: '不支持的传输方式',
  size: '正文超过 32 MiB', identity: '请求或 Key 标识异常', parse: 'JSON 解析失败',
  model: '缺少模型', input: '缺少有效输入', session: '会话标识缺失或无效',
  capacity: '在途记录已满', busy: '大请求处理繁忙', worker: '后台解析异常',
}
const sources: Record<string, string> = {
  clientMetadata: '客户端元数据', turnBody: '正文轮次元数据', turnHeader: '轮次元数据请求头',
  body: '正文会话字段', header: '会话请求头', context: '上下文字段',
}
const decisions: Record<string, string> = {
  rewritten: '已改写', disabled: '改写开关关闭', blocked: '提前重试已拦截',
  lateMatch: '转发后才识别', bodyChanged: '完整正文不同', notEditable: '无可改写的用户文本',
  chat: '仅监测：Chat Completions', websocket: '仅监测：WebSocket', large: '仅监测：超过 8 MiB',
  rewrittenFromAttempt: '已改写：最终尝试确认过载',
  attempt: '仅监测：尝试事件补记', log: '仅监测：日志补记',
}
const protocols: Record<string, string> = { openai: 'Responses', chat_completions: 'Chat Completions' }
const breakdowns = computed(() => [
  { name: '跳过原因', counts: status.value?.skipReasons, labels: reasons },
  { name: '会话来源', counts: status.value?.sessionSources, labels: sources },
  { name: '跟踪协议', counts: status.value?.protocols, labels: protocols },
].map(group => ({
  name: group.name,
  rows: Object.entries(group.counts ?? {}).sort((a, b) => b[1] - a[1])
    .map(([key, count]) => ({ label: group.labels[key] || key, count })),
})))
const loading = ref(false)
const error = ref('')
async function refresh() {
  if (loading.value) return
  loading.value = true
  error.value = ''
  try { status.value = await request<Snapshot>('GET', 'api/replay') }
  catch (e) { error.value = (e as Error).message }
  finally { loading.value = false }
}
</script>

<template>
  <div class="replay">
    <ZButton :loading="loading" @click="refresh">{{ status ? '刷新重放记录' : '查看重放记录' }}</ZButton>
    <p v-if="error" class="notice tone-danger" role="alert">{{ error }}</p>
    <template v-if="status">
      <p class="help">已跟踪 {{ status.tracked }} · 跳过 {{ status.skipped }} · 最终过载 {{ status.overloaded }} · 重放 {{ status.matched }} · 改写 {{ status.rewritten }} · 拦截 {{ status.blocked }}</p>
      <p class="help">CPR 内部尝试：符合条件 {{ status.attemptMatches }} · 改写 {{ status.attemptRewrites }}（不计入客户端重放）</p>
      <p class="help">最终过载按请求计数，含未关联 {{ status.unlinked }} 条、日志补记 {{ status.recovered }} 条。两个分类可以重叠。</p>
      <p v-if="status.discarded" class="notice tone-danger" role="status">过载索引已满，有 {{ status.discarded }} 条过载无法跟踪后续重放。</p>
      <div class="breakdowns">
        <section v-for="group in breakdowns" :key="group.name">
          <strong>{{ group.name }}</strong>
          <dl v-if="group.rows.length">
            <template v-for="row in group.rows" :key="row.label"><dt>{{ row.label }}</dt><dd>{{ row.count }}</dd></template>
          </dl>
          <p v-else class="help">暂无数据</p>
        </section>
      </div>
      <p class="help">仅显示本实例最近 100 条已结束或已拦截的重放。关闭识别并保存或重启插件会清空统计。</p>
      <div v-if="status.events.length" class="records">
        <table aria-label="过载后重放记录">
          <thead><tr><th>重放时间</th><th>协议</th><th>间隔</th><th>匹配范围</th><th>改写结果</th><th>追加空格</th><th>原账号</th><th>接手首账号</th><th>请求结果</th></tr></thead>
          <tbody><tr v-for="(row, i) in status.events" :key="i">
            <td>{{ date(row.at) }}</td><td>{{ protocols[row.protocol] || row.protocol }}</td><td>{{ (row.delayMs / 1000).toFixed(1) }} 秒</td>
            <td>{{ row.exact ? '完整正文' : '仅输入' }}</td>
            <td>{{ decisions[row.decision] || row.decision || '未记录' }}</td>
            <td>{{ row.rewriteCount || '—' }}</td>
            <td>{{ names.get(row.origin) || row.origin }}</td>
            <td>{{ row.receiver ? names.get(row.receiver) || row.receiver : '—' }}</td>
            <td>{{ labels[row.outcome] }}</td>
          </tr></tbody>
        </table>
      </div>
      <p v-else class="help">暂无重放记录。</p>
    </template>
  </div>
</template>

<style scoped>
.replay, .replay > p, .records { margin-top: 12px; }
.records { max-height: 360px; overflow: auto; }
.breakdowns { display: grid; gap: 12px; grid-template-columns: repeat(auto-fit, minmax(min(100%, 220px), 1fr)); margin-top: 12px; font-size: 13px; }
.breakdowns section { border: 1px solid var(--z-color-border, #d8e0ea); border-radius: 8px; padding: 12px; }
.breakdowns dl { display: grid; grid-template-columns: 1fr auto; gap: 6px 12px; margin: 8px 0 0; }
.breakdowns dd { margin: 0; text-align: right; font-variant-numeric: tabular-nums; }
table { width: 100%; border-collapse: collapse; white-space: nowrap; text-align: left; font-size: 12px; }
th, td { padding: 10px; border-bottom: 1px solid var(--z-color-border, #d8e0ea); }
</style>
