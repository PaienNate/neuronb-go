<script setup lang="ts">
import { computed, shallowRef } from 'vue'
import { useI18n } from 'vue-i18n'
import { InfoFilled } from '@element-plus/icons-vue'
import type { FormItemRule, UploadRawFile } from 'element-plus'
import type { SchemaField } from '@/client/types.gen'
import {
  bytesToBase64,
  digestPreviewHex,
  localizedSchemaField,
  upperFirstLetter,
} from '@/utils/schema'
import JsonCodeEditor from '@/components/JsonCodeEditor.vue'

const modelValue = defineModel<unknown>({ required: false })

const props = defineProps<{
  field: SchemaField
  defaultValue?: unknown
}>()

const { t, locale } = useI18n()
const fileDigest = shallowRef('')

const labelText = computed(() => upperFirstLetter(localizedSchemaField(props.field, 'name', locale.value)))
const descText = computed(() => localizedSchemaField(props.field, 'description', locale.value))
const isRequired = computed(() => props.field.attribute === 'required')
const isJsonField = computed(
  () => props.field.type === 'json' || props.field.key === 'schema',
)
const isLongString = computed(
  () => isJsonField.value || (props.field.type === 'string' && (props.field.valid?.length ?? 0) >= 2048),
)

const placeholderText = computed(() => {
  if (props.defaultValue !== undefined && props.defaultValue !== null) {
    return String(props.defaultValue)
  }
  return ''
})

const mapOptions = computed(() => props.field.valid?.map ?? [])

const stringValue = computed({
  get: () => (modelValue.value == null ? '' : String(modelValue.value)),
  set: (v: string) => {
    modelValue.value = v
  },
})

const intInputValue = computed({
  get: () => (modelValue.value == null ? '' : String(modelValue.value)),
  set: (v: string) => {
    const trimmed = v.trim()
    if (trimmed === '') {
      modelValue.value = undefined
      return
    }
    const n = Number(trimmed)
    modelValue.value = Number.isNaN(n) ? trimmed : n
  },
})

const boolValue = computed({
  get: () => Boolean(modelValue.value),
  set: (v: boolean) => {
    modelValue.value = v
  },
})

const mapValue = computed({
  get: () => modelValue.value as number | undefined,
  set: (v: number | undefined) => {
    modelValue.value = v
  },
})

const rules = computed<FormItemRule[]>(() => {
  const list: FormItemRule[] = []
  if (isRequired.value) {
    list.push({
      required: true,
      message: t('config.fieldRequired'),
      trigger: props.field.type === 'map' || props.field.type === 'bool' ? 'change' : 'blur',
    })
  }
  const valid = props.field.valid
  if (props.field.type === 'int' && valid) {
    list.push({
      validator: (_rule, value, cb) => {
        if (value === undefined || value === null || value === '') {
          cb()
          return
        }
        const n = Number(value)
        if (!Number.isInteger(n)) {
          cb(new Error(t('config.intRequiredError')))
          return
        }
        if (valid.min !== undefined && n < valid.min) {
          cb(new Error(t('config.minRangeError', { min: valid.min })))
          return
        }
        if (valid.max !== undefined && n > valid.max) {
          cb(new Error(t('config.maxRangeError', { max: valid.max })))
          return
        }
        cb()
      },
      trigger: 'blur',
    })
  }
  if ((props.field.type === 'string' || props.field.type === 'json') && valid?.length) {
    list.push({
      max: valid.length,
      message: t('config.maxLengthError', { length: valid.length }),
      trigger: 'blur',
    })
  }
  if (props.field.type === 'string' && valid?.regex) {
    list.push({
      validator: (_rule, value, cb) => {
        if (!value && !isRequired.value) {
          cb()
          return
        }
        let pattern = valid.regex ?? ''
        if (pattern.startsWith('/') && pattern.endsWith('/') && pattern.length > 2) {
          pattern = pattern.slice(1, -1)
        }
        try {
          const re = new RegExp(pattern)
          if (!re.test(String(value ?? ''))) {
            cb(new Error(t('config.regexFormatError')))
            return
          }
        } catch {
          // ignore malformed schema regex
        }
        cb()
      },
      trigger: 'blur',
    })
  }
  if (isJsonField.value) {
    list.push({
      validator: (_rule, value, cb) => {
        if (!value || String(value).trim() === '') {
          cb()
          return
        }
        try {
          JSON.parse(String(value))
          cb()
        } catch {
          cb(new Error(t('config.invalidJsonError')))
        }
      },
      trigger: 'blur',
    })
  }
  return list
})

async function handleFileUpload(rawFile: UploadRawFile) {
  const buf = await rawFile.arrayBuffer()
  const bytes = new Uint8Array(buf)
  modelValue.value = bytesToBase64(bytes)
  fileDigest.value = await digestPreviewHex(bytes)
  return false
}

function clearFile() {
  modelValue.value = ''
  fileDigest.value = ''
}
</script>

<template>
  <el-col :span="12">
    <el-form-item
      class="node-config-param-item"
      :prop="props.field.key"
      :rules="rules"
      :required="isRequired"
    >
      <template #label>
        <span class="param-label">{{ labelText }}</span>
        <el-popover
          v-if="descText"
          placement="top-start"
          :width="300"
          trigger="hover"
          :content="descText"
        >
          <template #reference>
            <el-icon class="help-icon"><InfoFilled /></el-icon>
          </template>
        </el-popover>
      </template>

      <!-- Number (original Neuron uses plain text input, no stepper arrows) -->
      <el-input
        v-if="props.field.type === 'int'"
        v-model="intInputValue"
        :placeholder="placeholderText"
      />

      <!-- JSON / Custom Schema Template (CodeMirror 6 syntax highlighted) -->
      <JsonCodeEditor
        v-else-if="isJsonField"
        v-model="stringValue"
        :placeholder="placeholderText"
        :min-height="150"
      />

      <!-- Long Plain String -->
      <el-input
        v-else-if="isLongString"
        v-model="stringValue"
        class="json-textarea"
        type="textarea"
        :rows="6"
        :placeholder="placeholderText"
      />

      <!-- String -->
      <el-input
        v-else-if="props.field.type === 'string'"
        v-model.trim="stringValue"
        :placeholder="placeholderText"
      />

      <!-- Boolean -->
      <el-radio-group v-else-if="props.field.type === 'bool'" v-model="boolValue">
        <el-radio :value="true">True</el-radio>
        <el-radio :value="false">False</el-radio>
      </el-radio-group>

      <!-- File -->
      <div v-else-if="props.field.type === 'file'" class="file-param">
        <div class="file-actions">
          <el-upload
            action=""
            class="file-upload"
            :show-file-list="false"
            :before-upload="handleFileUpload"
          >
            <el-button size="small">{{ $t('common.uploadFile') }}</el-button>
          </el-upload>
          <el-button v-if="stringValue" size="small" link type="primary" @click="clearFile">
            {{ $t('config.clearUploadedFile') }}
          </el-button>
        </div>
        <div v-if="stringValue" class="file-content-preview">
          <span class="preview-label">Content-MD5:</span>
          <span>{{ fileDigest || stringValue.slice(0, 32) }}</span>
        </div>
      </div>

      <!-- Map (Neuron rule: <3 options radio, >=3 options select) -->
      <template v-else-if="props.field.type === 'map'">
        <el-radio-group v-if="mapOptions.length < 3" v-model="mapValue">
          <el-radio v-for="opt in mapOptions" :key="opt.value" :value="opt.value">
            {{ upperFirstLetter(opt.key) }}
          </el-radio>
        </el-radio-group>
        <el-select
          v-else
          v-model="mapValue"
          class="full-width"
          :placeholder="$t('common.pleaseSelect')"
        >
          <el-option
            v-for="opt in mapOptions"
            :key="opt.value"
            :value="opt.value"
            :label="upperFirstLetter(opt.key)"
          />
        </el-select>
      </template>
    </el-form-item>
  </el-col>
</template>

<style lang="scss" scoped>
.node-config-param-item {
  :deep(.el-form-item__label) {
    position: relative;
    z-index: 1;
    display: inline-flex;
    align-items: center;
    color: var(--color-normal-font);
  }
}

.param-label {
  margin-right: 8px;
}

.help-icon {
  font-size: 18px;
  color: #4d4d4d;
  cursor: pointer;
}

.full-width {
  width: 100%;
}

.json-textarea {
  :deep(textarea) {
    font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    font-size: 13px;
    line-height: 1.5;
  }
}

.file-param {
  width: 100%;
}

.file-actions {
  display: flex;
  align-items: center;
  gap: 16px;
}

.file-content-preview {
  font-size: 12px;
  color: #4d4d4d;
  margin-top: 4px;
}

.preview-label {
  color: var(--main-label-color);
  margin-right: 8px;
}
</style>
