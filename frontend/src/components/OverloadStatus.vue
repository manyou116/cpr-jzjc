<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { ZButton } from '@codex-proxy/ui/button'
import { api, date } from '../api'
import type { Account, OverloadStatus } from '../types'

const props = defineProps<{ accounts: Account[]; savedEnabled: boolean }>()
const opened = ref(false)
const loading = ref(false)
const status = ref<OverloadStatus | null>(null)
const error = ref('')
const notice = ref('')
const refreshedAt = ref<number | null>(null)
const now = ref(Date.now())
let clock: ReturnType<typeof setInterval> | undefined
let disposed = false
let generation = 0
watch(() => props.savedEnabled, enabled => {
  generation++
  loading.value = false; error.value = ''; notice.value = ''
  if (!enabled) { status.value = { accounts: [], error: null }; refreshedAt.value = Date.now() }
  else if (opened.value) void refresh()
})
onUnmounted(() => { disposed = true; if (clock) clearInterval(clock) })
const names = computed(() => new Map(props.accounts.map(a => [a.id, a.email || a.name || a.id])))
const rows = computed(() => [...(status.value?.accounts || [])].sort((a, b) => b.until - a.until || a.accountId.localeCompare(b.accountId)))
const remaining = (until: number) => until > now.value ? `${Math.ceil((until - now.value) / 60000)} 分钟` : '已解除或到期'
async function refresh() {
  if (loading.value) return
  const current = generation
  loading.value = true; error.value = ''; notice.value = ''
  try {
    const result = await api.overload()
    if (!disposed && current === generation) { status.value = result; refreshedAt.value = Date.now(); now.value = Date.now() }
  } catch (e) { if (!disposed && current === generation) error.value = (e as Error).message }
  finally { if (!disposed && current === generation) loading.value = false }
}
function toggle() {
  opened.value = !opened.value
  if (opened.value) {
    now.value = Date.now()
    clock = setInterval(() => { now.value = Date.now() }, 1000)
    void refresh()
  } else if (clock) { clearInterval(clock); clock = undefined }
}
async function change(accountId: string, action: 'release' | 'reset') {
  if (loading.value) return
  const current = generation
  loading.value = true; error.value = ''; notice.value = ''
  try {
    const result = await api.updateOverload(accountId, action)
    if (!disposed && current === generation) {
      status.value = result; refreshedAt.value = Date.now(); now.value = Date.now()
      if (!result.error) notice.value = `${names.value.get(accountId) || accountId}：${action === 'release' ? '已解除本次回避，等级保留' : '已解除回避并重置等级'}。`
    }
  } catch (e) { if (!disposed && current === generation) error.value = (e as Error).message }
  finally { if (!disposed && current === generation) loading.value = false }
}
</script>

<template>
  <div class="overload-status">
    <div class="status-actions">
      <ZButton :aria-expanded="opened" @click="toggle">{{ opened ? '收起回避列表' : '查看回避列表' }}</ZButton>
      <ZButton v-if="opened" :loading="loading" @click="refresh">刷新回避列表</ZButton>
      <span v-if="opened && refreshedAt" class="help">列表更新于 {{ date(refreshedAt) }}</span>
    </div>
    <template v-if="opened">
      <p class="help">列表按需读取，不自动轮询；剩余时间在本地更新。解除本次回避会保留等级，重置等级同时解除回避。操作立即生效，不需要保存参数。</p>
      <p v-if="error || status?.error" class="notice tone-danger" role="alert">{{ error || status?.error }}</p>
      <p v-if="notice" class="notice tone-success" role="status">{{ notice }}</p>
      <div v-if="status" class="overload-table">
        <table v-if="rows.length">
          <caption class="help">账户过载回避状态（最新错误请点击刷新查看）</caption>
          <thead><tr><th scope="col">账户</th><th scope="col">等级</th><th scope="col">剩余时间 / 截止时间</th><th scope="col">最近过载</th><th scope="col">操作</th></tr></thead>
          <tbody><tr v-for="row in rows" :key="row.accountId">
            <td><b>{{ names.get(row.accountId) || row.accountId }}</b><small v-if="names.has(row.accountId)" class="mono">{{ row.accountId }}</small></td>
            <td>{{ row.level }} 级</td>
            <td>{{ remaining(row.until) }}<small>{{ date(row.until) }}</small></td>
            <td>{{ date(row.lastAt) }}</td>
            <td><div class="status-actions">
              <ZButton size="small" :disabled="loading || row.until <= now" :aria-label="`解除 ${names.get(row.accountId) || row.accountId} 的本次回避`" @click="change(row.accountId, 'release')">解除本次回避</ZButton>
              <ZButton size="small" :disabled="loading" :aria-label="`重置 ${names.get(row.accountId) || row.accountId} 的回避等级`" @click="change(row.accountId, 'reset')">重置等级</ZButton>
            </div></td>
          </tr></tbody>
        </table>
        <p v-else class="help">暂无过载回避记录。</p>
      </div>
      <p v-else-if="loading" class="help" role="status">正在读取回避状态…</p>
    </template>
  </div>
</template>

<style scoped>
.overload-status { margin-top: 20px; }
.status-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
.overload-status > p { margin-top: 12px; }
.overload-table { overflow-x: auto; margin-top: 12px; }
table { width: 100%; border-collapse: collapse; text-align: left; font-size: 12px; }
caption { text-align: left; padding: 0 0 8px; }
th, td { padding: 10px 12px; border-bottom: 1px solid var(--z-color-border, #d8e0ea); vertical-align: top; }
th { white-space: nowrap; }
small { display: block; margin-top: 4px; color: var(--z-color-text-tertiary, #535b67); overflow-wrap: anywhere; }
</style>
