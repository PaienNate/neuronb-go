<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import { ArrowDown } from '@element-plus/icons-vue'
import { setLocale } from '@/i18n'

const { locale } = useI18n()

const langOptions = [
  { label: '中文', value: 'zh' as const },
  { label: 'English', value: 'en' as const },
]

const currentLangLabel = computed(
  () => langOptions.find((l) => l.value === locale.value)?.label ?? '中文',
)

function handleChangeLang(cmd: 'zh' | 'en') {
  setLocale(cmd)
}
</script>

<template>
  <header class="app-header">
    <div class="header-inner">
      <div class="header-left">
        <div class="brand-title">
          <svg class="brand-mark" viewBox="0 0 24 24" width="22" height="22" fill="none" aria-hidden="true">
            <rect x="2" y="3" width="20" height="5" rx="1.5" fill="#189bfe" />
            <rect x="2" y="10" width="13" height="4.5" rx="1.5" fill="#5db9fe" />
            <rect x="2" y="16.5" width="8" height="4.5" rx="1.5" fill="#93c5fd" />
            <path d="M17 19L21 15L17 11" stroke="#38bdf8" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" />
          </svg>
          <span class="brand-name">NORTHBOUND</span>
        </div>
      </div>

      <div class="header-right">
        <el-dropdown class="header-dropdown" trigger="click" @command="handleChangeLang">
          <span class="dropdown-trigger">
            {{ currentLangLabel }}
            <el-icon class="trigger-arrow"><ArrowDown /></el-icon>
          </span>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item
                v-for="item in langOptions"
                :key="item.value"
                :command="item.value"
                :class="{ 'is-active-lang': item.value === locale }"
              >
                {{ item.label }}
              </el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
      </div>
    </div>
  </header>
</template>

<style lang="scss" scoped>
.app-header {
  position: fixed;
  top: 0;
  left: 0;
  right: 0;
  height: var(--header-height);
  background: #0c283e;
  color: #ffffff;
  z-index: 100;
}

.header-inner {
  height: 100%;
  max-width: 1250px;
  margin: 0 auto;
  padding: 0 16px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}

.brand-title {
  display: inline-flex;
  align-items: center;
  gap: 10px;
  user-select: none;
}

.brand-mark {
  display: block;
  flex-shrink: 0;
}

.brand-name {
  font-size: 16px;
  font-weight: 600;
  letter-spacing: 0.08em;
  color: #f8fafc;
}

.dropdown-trigger {
  display: inline-flex;
  align-items: center;
  color: #ffffff;
  cursor: pointer;
  font-size: 14px;
}

.trigger-arrow {
  margin-left: 6px;
}

.is-active-lang {
  color: #189bfe;
  font-weight: 600;
}
</style>
