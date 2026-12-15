<script setup lang="ts">
import { computed, ref, shallowRef, watch } from 'vue'
import { ArrowDown, ArrowRight } from '@element-plus/icons-vue'
import type { SourceMeta } from '@/client/types.gen'

const modelValue = defineModel<Record<string, string[]>>({ required: true })

const props = defineProps<{
  sources: SourceMeta[]
}>()

const collapseMode = shallowRef<'expand' | 'collapse' | ''>('collapse')
const activeNames = ref<string[]>([])

const allSourceNames = computed(() => props.sources.map((s) => s.name))

watch(
  () => props.sources,
  (list) => {
    const next: Record<string, string[]> = { ...modelValue.value }
    for (const s of list) {
      if (!next[s.name]) {
        next[s.name] = []
      }
    }
    modelValue.value = next
    activeNames.value = []
    collapseMode.value = 'collapse'
  },
  { immediate: true },
)

function handleSwitchCollapse(val: 'expand' | 'collapse') {
  activeNames.value = val === 'expand' ? [...allSourceNames.value] : []
}

function handleCollapseChange() {
  if (activeNames.value.length === allSourceNames.value.length && allSourceNames.value.length > 0) {
    collapseMode.value = 'expand'
  } else if (activeNames.value.length === 0) {
    collapseMode.value = 'collapse'
  } else {
    collapseMode.value = ''
  }
}

function isAllChecked(src: SourceMeta): boolean {
  const groups = src.groups ?? []
  const picked = modelValue.value[src.name] ?? []
  return groups.length > 0 && picked.length === groups.length
}

function isIndeterminate(src: SourceMeta): boolean {
  const groups = src.groups ?? []
  const picked = modelValue.value[src.name] ?? []
  return picked.length > 0 && picked.length < groups.length
}

function toggleSourceAll(src: SourceMeta, checked: boolean) {
  modelValue.value = {
    ...modelValue.value,
    [src.name]: checked ? [...(src.groups ?? [])] : [],
  }
}

function updateSourceGroups(sourceName: string, groups: string[]) {
  modelValue.value = {
    ...modelValue.value,
    [sourceName]: groups,
  }
}
</script>

<template>
  <div class="batch-sub-wrap">
    <div class="collapse-toolbar">
      <el-radio-group
        v-model="collapseMode"
        size="small"
        @change="(v: string | number | boolean | undefined) => handleSwitchCollapse(v as 'expand' | 'collapse')"
      >
        <el-radio-button value="expand">{{ $t('common.expandAll') }}</el-radio-button>
        <el-radio-button value="collapse">{{ $t('common.collapseAll') }}</el-radio-button>
      </el-radio-group>
    </div>

    <section class="source-tree-box" :class="{ 'is-empty': props.sources.length === 0 }">
      <el-collapse
        v-if="props.sources.length > 0"
        v-model="activeNames"
        @change="handleCollapseChange"
      >
        <el-collapse-item
          v-for="src in props.sources"
          :key="src.name"
          :name="src.name"
        >
          <template #title>
            <el-icon class="arrow-icon">
              <ArrowDown v-if="activeNames.includes(src.name)" />
              <ArrowRight v-else />
            </el-icon>
            <el-checkbox
              :model-value="isAllChecked(src)"
              :indeterminate="isIndeterminate(src)"
              class="source-check"
              @click.stop
              @change="(val: string | number | boolean) => toggleSourceAll(src, Boolean(val))"
            >
              {{ src.name }}
            </el-checkbox>
          </template>

          <div class="groups-wrapper">
            <el-checkbox-group
              v-if="(src.groups ?? []).length > 0"
              :model-value="modelValue[src.name] ?? []"
              @update:model-value="(vals: unknown) => updateSourceGroups(src.name, vals as string[])"
            >
              <el-checkbox
                v-for="g in src.groups ?? []"
                :key="g"
                :value="g"
                class="group-item"
              >
                {{ g }}
              </el-checkbox>
            </el-checkbox-group>
            <span v-else class="empty-text">{{ $t('common.emptyData') }}</span>
          </div>
        </el-collapse-item>
      </el-collapse>
      <span v-else class="empty-text">{{ $t('common.emptyData') }}</span>
    </section>
  </div>
</template>

<style lang="scss" scoped>
.batch-sub-wrap {
  width: 100%;
}

.collapse-toolbar {
  text-align: right;
  margin-bottom: 10px;
}

.source-tree-box {
  width: 100%;
  max-height: 400px;
  min-height: 200px;
  overflow-y: auto;
  border: 1px solid #dcdfe6;
  border-radius: 10px;
  padding: 0 10px;

  &.is-empty {
    display: flex;
    align-items: center;
    justify-content: center;
  }

  :deep(.el-collapse),
  :deep(.el-collapse-item__header),
  :deep(.el-collapse-item__wrap) {
    border: none;
  }

  :deep(.el-collapse-item__arrow) {
    display: none;
  }

  :deep(.el-collapse-item__header) {
    height: 36px;
    line-height: 36px;
  }

  :deep(.el-collapse-item__content) {
    padding-bottom: 8px;
  }
}

.arrow-icon {
  color: #96999c;
  margin-right: 8px;
}

.source-check {
  font-weight: 500;
}

.groups-wrapper {
  padding: 0 46px;
}

.group-item {
  display: flex;
  margin-bottom: 4px;
}

.empty-text {
  color: var(--color-grey-font);
}
</style>
