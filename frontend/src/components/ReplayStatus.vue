<script setup lang="ts">
import { computed, ref } from 'vue'
import { ZButton } from '@codex-proxy/ui/button'
import { date, request } from '../api'
import type { Account } from '../types'

interface Replay {
  at: number
  delayMs: number
  origin: string
  receiver: string | null
  exact: boolean
  rewriteCount: number
  outcome: 'success' | 'overloaded' | 'blocked' | 'other'
}
interface Snapshot {
  tracked: number
  skipped: number
  overloaded: number
  matched: number
  blocked: number
  rewritten: number
  events: Replay[]
}
const props = defineProps<{ accounts: Account[] }>()
const names = computed(() => new Map(props.accounts.map(a => [a.id, a.email || a.name || a.id])))
const labels = { success: '成功', overloaded: '再次过载', blocked: '本地拦截', other: '其他' }
const status = ref<Snapshot>()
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
      <p class="help">仅显示本实例最近 100 条已结束或已拦截的重放。关闭识别并保存或重启插件会清空统计。</p>
      <div v-if="status.events.length" class="records">
        <table aria-label="过载后重放记录">
          <thead><tr><th>重放时间</th><th>间隔</th><th>匹配范围</th><th>追加空格</th><th>原账号</th><th>接手首账号</th><th>请求结果</th></tr></thead>
          <tbody><tr v-for="(row, i) in status.events" :key="i">
            <td>{{ date(row.at) }}</td><td>{{ (row.delayMs / 1000).toFixed(1) }} 秒</td>
            <td>{{ row.exact ? '完整正文' : '仅输入' }}</td>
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
table { width: 100%; border-collapse: collapse; white-space: nowrap; text-align: left; font-size: 12px; }
th, td { padding: 10px; border-bottom: 1px solid var(--z-color-border, #d8e0ea); }
</style>
