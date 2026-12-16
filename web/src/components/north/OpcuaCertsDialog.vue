<script setup lang="ts">
import { ref, shallowRef, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { Download, Key, Upload, Check, Delete } from '@element-plus/icons-vue'
import { useI18n } from 'vue-i18n'
import {
  deleteClientCert,
  exportServerCert,
  getServerCert,
  listClientCerts,
  selfSignServerCert,
  trustClientCert,
  uploadClientCert,
  uploadServerCert,
} from '@/client/sdk.gen'
import type { ClientCertInfoReadable, ServerCertInfo } from '@/client/types.gen'
import { showApiError } from '@/api/client'

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  nodeName: string
}>()

const { t } = useI18n()

const activeTab = shallowRef<'server' | 'client'>('server')
const isLoading = shallowRef(false)
const isActionLoading = shallowRef(false)

const serverCert = ref<ServerCertInfo | null>(null)
const clientCerts = ref<ClientCertInfoReadable[]>([])

const showServerUpload = shallowRef(false)
const serverCertPem = shallowRef('')
const serverKeyPem = shallowRef('')

const showClientUpload = shallowRef(false)
const clientCertPem = shallowRef('')

async function loadAll() {
  if (!props.nodeName) return
  isLoading.value = true
  try {
    const [srvRes, cliRes] = await Promise.all([
      getServerCert({ query: { app_name: props.nodeName } }),
      listClientCerts({ query: { app_name: props.nodeName } }),
    ])
    if (srvRes.error) {
      showApiError(srvRes.error)
    } else {
      serverCert.value = srvRes.data?.exists && srvRes.data.cert ? srvRes.data.cert : null
    }
    if (cliRes.error) {
      showApiError(cliRes.error)
    } else {
      clientCerts.value = cliRes.data?.certs ?? []
    }
  } finally {
    isLoading.value = false
  }
}

watch(visible, (open) => {
  if (open) {
    activeTab.value = 'server'
    showServerUpload.value = false
    showClientUpload.value = false
    serverCertPem.value = ''
    serverKeyPem.value = ''
    clientCertPem.value = ''
    loadAll()
  }
})

async function handleSelfSign() {
  isActionLoading.value = true
  try {
    const { data, error } = await selfSignServerCert({
      body: { app_name: props.nodeName, days_valid: 3650 },
    })
    if (error) {
      showApiError(error)
      return
    }
    serverCert.value = data?.cert ?? null
    ElMessage.success(t('config.certGeneratedSuccess'))
  } finally {
    isActionLoading.value = false
  }
}

async function handleDownloadServerCert() {
  isActionLoading.value = true
  try {
    const { data, error } = await exportServerCert({
      query: { app_name: props.nodeName },
      parseAs: 'blob',
    })
    if (error || !data) {
      showApiError(error)
      return
    }
    const blob = data instanceof Blob ? data : new Blob([data as BlobPart], { type: 'application/pkix-cert' })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = `${props.nodeName}-server-cert.der`
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
  } finally {
    isActionLoading.value = false
  }
}

async function handleUploadServerCert() {
  if (!serverCertPem.value.trim() || !serverKeyPem.value.trim()) {
    ElMessage.warning(t('common.pleaseEnter'))
    return
  }
  isActionLoading.value = true
  try {
    const { data, error } = await uploadServerCert({
      body: {
        app_name: props.nodeName,
        cert: serverCertPem.value.trim(),
        key: serverKeyPem.value.trim(),
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    serverCert.value = data?.cert ?? null
    showServerUpload.value = false
    serverCertPem.value = ''
    serverKeyPem.value = ''
    ElMessage.success(t('config.certUploadSuccess'))
  } finally {
    isActionLoading.value = false
  }
}

async function handleUploadClientCert() {
  if (!clientCertPem.value.trim()) {
    ElMessage.warning(t('common.pleaseEnter'))
    return
  }
  isActionLoading.value = true
  try {
    const { error } = await uploadClientCert({
      body: {
        app_name: props.nodeName,
        cert: clientCertPem.value.trim(),
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    showClientUpload.value = false
    clientCertPem.value = ''
    ElMessage.success(t('config.certUploadSuccess'))
    await loadAll()
  } finally {
    isActionLoading.value = false
  }
}

function asCert(row: unknown): ClientCertInfoReadable {
  return row as ClientCertInfoReadable
}

async function handleTrustClient(cert: ClientCertInfoReadable) {
  isActionLoading.value = true
  try {
    const { error } = await trustClientCert({
      body: { app_name: props.nodeName, fingerprint: cert.fingerprint },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('config.trustSuccess'))
    await loadAll()
  } finally {
    isActionLoading.value = false
  }
}

async function handleDeleteClient(cert: ClientCertInfoReadable) {
  try {
    await ElMessageBox.confirm(t('config.deleteCertConfirm'), t('common.warning'), {
      confirmButtonText: t('common.confirm'),
      cancelButtonText: t('common.cancel'),
      type: 'warning',
    })
  } catch {
    return
  }
  isActionLoading.value = true
  try {
    const { error } = await deleteClientCert({
      query: { app_name: props.nodeName, fingerprint: cert.fingerprint },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.operateSuccessfully'))
    await loadAll()
  } finally {
    isActionLoading.value = false
  }
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="820"
    class="common-dialog"
    :title="`${$t('config.certManagement')} - ${props.nodeName}`"
    destroy-on-close
  >
    <el-tabs v-model="activeTab" v-loading="isLoading">
      <el-tab-pane :label="$t('config.serverCert')" name="server">
        <div class="tab-toolbar">
          <el-button type="primary" size="small" :icon="Key" :loading="isActionLoading" @click="handleSelfSign">
            {{ $t('config.generateSelfSigned') }}
          </el-button>
          <el-button
            size="small"
            :icon="Download"
            :disabled="!serverCert"
            :loading="isActionLoading"
            @click="handleDownloadServerCert"
          >
            {{ $t('config.downloadCert') }}
          </el-button>
          <el-button size="small" :icon="Upload" @click="showServerUpload = !showServerUpload">
            {{ $t('config.uploadServerCert') }}
          </el-button>
        </div>

        <div v-if="showServerUpload" class="upload-box">
          <el-input
            v-model="serverCertPem"
            type="textarea"
            :rows="4"
            :placeholder="$t('config.certPemPlaceholder')"
            class="pem-textarea"
          />
          <el-input
            v-model="serverKeyPem"
            type="textarea"
            :rows="4"
            :placeholder="$t('config.keyPemPlaceholder')"
            class="pem-textarea"
          />
          <div class="upload-actions">
            <el-button type="primary" size="small" :loading="isActionLoading" @click="handleUploadServerCert">
              {{ $t('common.submit') }}
            </el-button>
            <el-button size="small" @click="showServerUpload = false">{{ $t('common.cancel') }}</el-button>
          </div>
        </div>

        <el-descriptions v-if="serverCert" :column="1" border size="small" class="cert-desc">
          <el-descriptions-item :label="$t('config.certSubject')">{{ serverCert.subject }}</el-descriptions-item>
          <el-descriptions-item :label="$t('config.certIssuer')">{{ serverCert.issuer }}</el-descriptions-item>
          <el-descriptions-item :label="$t('config.certSerial')">
            <code>{{ serverCert.serial_number }}</code>
          </el-descriptions-item>
          <el-descriptions-item :label="$t('config.certFingerprint')">
            <code>{{ serverCert.fingerprint }}</code>
          </el-descriptions-item>
          <el-descriptions-item :label="$t('config.certValidFrom')">{{ serverCert.not_before }}</el-descriptions-item>
          <el-descriptions-item :label="$t('config.certValidTo')">{{ serverCert.not_after }}</el-descriptions-item>
          <el-descriptions-item :label="$t('config.certSANs')">
            {{ (serverCert.sans ?? []).join(', ') || '-' }}
          </el-descriptions-item>
        </el-descriptions>

        <el-empty v-else :description="$t('config.certNotFound')" :image-size="64" />
      </el-tab-pane>

      <el-tab-pane :label="$t('config.clientCerts')" name="client">
        <div class="tab-toolbar">
          <el-button type="primary" size="small" :icon="Upload" @click="showClientUpload = !showClientUpload">
            {{ $t('config.uploadClientCert') }}
          </el-button>
        </div>

        <div v-if="showClientUpload" class="upload-box">
          <el-input
            v-model="clientCertPem"
            type="textarea"
            :rows="4"
            :placeholder="$t('config.certPemPlaceholder')"
            class="pem-textarea"
          />
          <div class="upload-actions">
            <el-button type="primary" size="small" :loading="isActionLoading" @click="handleUploadClientCert">
              {{ $t('common.submit') }}
            </el-button>
            <el-button size="small" @click="showClientUpload = false">{{ $t('common.cancel') }}</el-button>
          </div>
        </div>

        <el-table :data="clientCerts" :empty-text="$t('config.noClientCerts')" size="small">
          <el-table-column :label="$t('config.certSubject')" prop="common_name" min-width="150" show-overflow-tooltip />
          <el-table-column :label="$t('config.certFingerprint')" prop="fingerprint" min-width="210" show-overflow-tooltip>
            <template #default="{ row }">
              <code class="fp-code">{{ row.fingerprint }}</code>
            </template>
          </el-table-column>
          <el-table-column :label="$t('config.certValidTo')" prop="not_after" width="165" show-overflow-tooltip />
          <el-table-column :label="$t('config.certStatus')" width="115">
            <template #default="{ row }">
              <el-tag v-if="row.trust_status === 1" type="success" size="small">
                {{ $t('config.certTrusted') }}
              </el-tag>
              <el-tag v-else type="warning" size="small">
                {{ $t('config.certRejected') }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column :label="$t('common.oper')" width="135">
            <template #default="{ row }">
              <el-button
                v-if="row.trust_status === 0"
                type="success"
                link
                size="small"
                :icon="Check"
                @click="handleTrustClient(asCert(row))"
              >
                {{ $t('config.trust') }}
              </el-button>
              <el-button
                type="danger"
                link
                size="small"
                :icon="Delete"
                @click="handleDeleteClient(asCert(row))"
              >
                {{ $t('common.delete') }}
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>
    </el-tabs>
  </el-dialog>
</template>

<style lang="scss" scoped>
.tab-toolbar {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 14px;
}

.upload-box {
  background: #f8fafc;
  border: 1px solid #ebeef5;
  border-radius: 6px;
  padding: 12px;
  margin-bottom: 16px;
}

.pem-textarea {
  margin-bottom: 10px;
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
}

.upload-actions {
  display: flex;
  gap: 8px;
  justify-content: flex-end;
}

.cert-desc {
  code {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 12px;
    word-break: break-all;
  }
}

.fp-code {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 11px;
}
</style>
