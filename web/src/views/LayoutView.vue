<script setup lang="ts">
import AppHeader from '@/components/AppHeader.vue'
import SideNav from '@/components/SideNav.vue'
import AppBreadcrumb from '@/components/AppBreadcrumb.vue'
</script>

<template>
  <div class="layout-shell">
    <AppHeader />
    <div class="layout-body">
      <div class="layout-container">
        <SideNav />
        <main class="layout-content">
          <AppBreadcrumb />
          <RouterView />
        </main>
      </div>
    </div>
  </div>
</template>

<style lang="scss" scoped>
.layout-shell {
  min-height: 100vh;
  background-color: var(--color-main-bg);
}

.layout-body {
  padding-top: var(--header-height);
}

.layout-container {
  display: flex;
  max-width: 1250px;
  margin: 0 auto;
  padding: 40px 16px;
}

.layout-content {
  flex: 1;
  min-width: 0;
}
</style>
