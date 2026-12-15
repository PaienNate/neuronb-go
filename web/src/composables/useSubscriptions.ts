import { ref, shallowRef, computed, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useI18n } from 'vue-i18n'
import {
  listSubscriptions,
  deleteSubscription,
  clearSubscriptions,
  updateSubscription,
} from '@/client/sdk.gen'
import type { Subscription } from '@/client/types.gen'
import { showApiError } from '@/api/client'

export interface SubscriptionRow extends Subscription {
  checked: boolean
}

export function useSubscriptions(nodeName: () => string) {
  const { t } = useI18n()

  const isLoading = shallowRef(false)
  const rows = ref<SubscriptionRow[]>([])

  const allChecked = computed({
    get: () => rows.value.length > 0 && rows.value.every((r) => r.checked),
    set: (val: boolean) => {
      rows.value.forEach((r) => {
        r.checked = val
      })
    },
  })

  const selectedRows = computed(() => rows.value.filter((r) => r.checked))

  async function fetchSubscriptions() {
    const app = nodeName()
    if (!app) return
    isLoading.value = true
    try {
      const { data, error } = await listSubscriptions({ path: { name: app } })
      if (error) {
        showApiError(error)
        return
      }
      rows.value = (data?.groups ?? []).map((g) => ({ ...g, checked: false }))
    } finally {
      isLoading.value = false
    }
  }

  async function unsubscribeOne(row: SubscriptionRow) {
    try {
      await ElMessageBox.confirm(t('config.unsubscribeGroupConfirm'), t('common.warning'), {
        confirmButtonText: t('common.confirm'),
        cancelButtonText: t('common.cancel'),
        type: 'warning',
      })
    } catch {
      return
    }
    const { error } = await deleteSubscription({
      path: { name: nodeName() },
      query: { source: row.source, group: row.group },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.operateSuccessfully'))
    await fetchSubscriptions()
  }

  async function batchUnsubscribe() {
    if (selectedRows.value.length === 0) return
    try {
      await ElMessageBox.confirm(t('config.unsubscribeInBulkConfirm'), t('common.warning'), {
        confirmButtonText: t('common.confirm'),
        cancelButtonText: t('common.cancel'),
        type: 'warning',
      })
    } catch {
      return
    }
    const app = nodeName()
    for (const r of selectedRows.value) {
      const { error } = await deleteSubscription({
        path: { name: app },
        query: { source: r.source, group: r.group },
      })
      if (error) {
        showApiError(error)
        break
      }
    }
    ElMessage.success(t('common.operateSuccessfully'))
    await fetchSubscriptions()
  }

  async function clearAll() {
    if (rows.value.length === 0) return
    try {
      await ElMessageBox.confirm(t('config.clearSubscriptionConfirm'), t('common.warning'), {
        confirmButtonText: t('common.confirm'),
        cancelButtonText: t('common.cancel'),
        type: 'warning',
      })
    } catch {
      return
    }
    const { error } = await clearSubscriptions({ path: { name: nodeName() } })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.operateSuccessfully'))
    await fetchSubscriptions()
  }

  async function saveEditedSubscription(
    source: string,
    group: string,
    topic: string,
    staticTags?: Record<string, unknown>,
  ): Promise<boolean> {
    const cleanTopic = topic.trim()
    const { error } = await updateSubscription({
      path: { name: nodeName() },
      body: {
        source,
        group,
        params:
          cleanTopic || staticTags
            ? {
                topic: cleanTopic || undefined,
                static_tags: staticTags,
              }
            : undefined,
      },
    })
    if (error) {
      showApiError(error)
      return false
    }
    ElMessage.success(t('common.submitSuccess'))
    await fetchSubscriptions()
    return true
  }

  watch(nodeName, () => fetchSubscriptions(), { immediate: true })

  return {
    isLoading,
    rows,
    allChecked,
    selectedRows,
    fetchSubscriptions,
    unsubscribeOne,
    batchUnsubscribe,
    clearAll,
    saveEditedSubscription,
  }
}
