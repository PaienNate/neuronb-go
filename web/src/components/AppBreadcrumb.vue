<script setup lang="ts">
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import { useI18n } from 'vue-i18n'

const route = useRoute()
const { t } = useI18n()

const showBreadcrumb = computed(() => !route.meta.hiddenBreadcrumb)

const crumbs = computed(() => {
  const items: Array<{ title: string; to?: string }> = []
  for (const matched of route.matched) {
    const key = matched.meta.titleKey as string | undefined
    if (key) {
      items.push({
        title: t(key),
        to: matched.path === route.path ? undefined : matched.path,
      })
    }
  }
  return items
})
</script>

<template>
  <el-breadcrumb v-if="showBreadcrumb && crumbs.length > 0" class="app-breadcrumb" separator="/">
    <el-breadcrumb-item v-for="(item, idx) in crumbs" :key="idx" :to="item.to">
      {{ item.title }}
    </el-breadcrumb-item>
  </el-breadcrumb>
</template>

<style lang="scss" scoped>
.app-breadcrumb {
  padding-top: 12px;
  padding-bottom: 12px;
  margin-bottom: 6px;
  font-size: 14px;
}
</style>
