import { ref, shallowRef, onMounted, onUnmounted } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useI18n } from 'vue-i18n'
import {
  listApps,
  listAppStates,
  controlApp,
  deleteApp,
  updateAppLogLevel,
} from '@/client/sdk.gen'
import type { NodeInfoReadable } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import { RUNNING_STATE } from '@/utils/schema'

const SHOW_MODE_KEY = 'neuron-nb-show-mode'

export function useNorthApps() {
  const { t } = useI18n()
  const router = useRouter()

  const apps = ref<NodeInfoReadable[]>([])
  const isLoading = shallowRef(false)
  const showType = shallowRef<'card' | 'list'>(
    (localStorage.getItem(SHOW_MODE_KEY) as 'card' | 'list') || 'list',
  )

  let pollTimer: number | undefined

  function setShowType(mode: 'card' | 'list') {
    showType.value = mode
    localStorage.setItem(SHOW_MODE_KEY, mode)
  }

  async function fetchApps(silent = false) {
    if (!silent) isLoading.value = true
    try {
      const { data, error } = await listApps()
      if (error) {
        if (!silent) showApiError(error)
        return
      }
      apps.value = data?.nodes ?? []
    } finally {
      if (!silent) isLoading.value = false
    }
  }

  async function refreshStates() {
    if (apps.value.length === 0) return
    const { data, error } = await listAppStates()
    if (error || !data?.states) return
    const stateMap = new Map(data.states.map((s) => [s.node, s]))
    apps.value = apps.value.map((app) => {
      const st = stateMap.get(app.name)
      if (!st) return app
      return { ...app, running: st.running, link: st.link }
    })
  }

  async function toggleAppRunning(app: NodeInfoReadable, start: boolean) {
    if (start && app.running === RUNNING_STATE.INIT) {
      ElMessage.warning(t('config.nodeNotConfiguredTip'))
      router.push({
        name: 'NorthDriverConfig',
        params: { node: app.name },
        query: { plugin: app.plugin },
      })
      return
    }
    const { data, error } = await controlApp({
      path: { name: app.name },
      body: { cmd: start ? 'start' : 'stop' },
    })
    if (error) {
      showApiError(error)
      return
    }
    if (data) {
      apps.value = apps.value.map((item) =>
        item.name === app.name ? { ...item, running: data.running, link: data.link } : item,
      )
    }
    ElMessage.success(t('common.operateSuccessfully'))
  }

  async function removeApp(app: NodeInfoReadable) {
    try {
      await ElMessageBox.confirm(
        t('config.deleteAppConfirm', { name: app.name }),
        t('common.warning'),
        {
          confirmButtonText: t('common.confirm'),
          cancelButtonText: t('common.cancel'),
          type: 'warning',
        },
      )
    } catch {
      return
    }
    const { error } = await deleteApp({ path: { name: app.name } })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.operateSuccessfully'))
    await fetchApps()
  }

  async function setDebugLogLevel(app: NodeInfoReadable) {
    const { error } = await updateAppLogLevel({
      path: { name: app.name },
      body: { level: 'debug' },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('config.debugLogUpdated'))
  }

  onMounted(() => {
    fetchApps()
    pollTimer = window.setInterval(refreshStates, 3000)
  })

  onUnmounted(() => {
    if (pollTimer !== undefined) {
      clearInterval(pollTimer)
    }
  })

  return {
    apps,
    isLoading,
    showType,
    setShowType,
    fetchApps,
    toggleAppRunning,
    removeApp,
    setDebugLogLevel,
  }
}
