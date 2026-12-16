<script setup lang="ts">
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import { Operation, Monitor } from '@element-plus/icons-vue'

const route = useRoute()

const activeMenu = computed(() => {
  if (route.path.startsWith('/monitoring/data')) {
    return '/monitoring/data'
  }
  if (route.path.startsWith('/configuration/plugin')) {
    return '/configuration/plugin'
  }
  return '/configuration/north-driver'
})
</script>

<template>
  <aside class="side-nav-wrap">
    <el-menu
      class="side-nav"
      router
      :default-active="activeMenu"
      :default-openeds="['/monitoring', '/configuration']"
    >
      <el-sub-menu index="/monitoring">
        <template #title>
          <div class="nav-item-content">
            <el-icon class="nav-icon"><Monitor /></el-icon>
            <span class="nav-label">{{ $t('monitoring.monitoring') }}</span>
          </div>
        </template>
        <el-menu-item index="/monitoring/data" class="nav-item">
          <div class="nav-item-content">
            <span class="nav-label">{{ $t('monitoring.dataMonitoring') }}</span>
          </div>
        </el-menu-item>
      </el-sub-menu>

      <el-sub-menu index="/configuration">
        <template #title>
          <div class="nav-item-content">
            <el-icon class="nav-icon"><Operation /></el-icon>
            <span class="nav-label">{{ $t('config.config') }}</span>
          </div>
        </template>
        <el-menu-item index="/configuration/north-driver" class="nav-item">
          <div class="nav-item-content">
            <span class="nav-label">{{ $t('config.northAppSetup') }}</span>
          </div>
        </el-menu-item>
        <el-menu-item index="/configuration/plugin" class="nav-item">
          <div class="nav-item-content">
            <span class="nav-label">{{ $t('config.pluginList') }}</span>
          </div>
        </el-menu-item>
      </el-sub-menu>
    </el-menu>
  </aside>
</template>

<style lang="scss" scoped>
.side-nav-wrap {
  width: 220px;
  flex-shrink: 0;
  padding-right: 20px;
}

.side-nav {
  border-right: none;
  background-color: transparent;

  :deep(.el-sub-menu__title) {
    height: 48px;
    padding-left: 10px !important;
    margin-bottom: 12px;
    background-color: transparent !important;
  }

  :deep(.el-menu) {
    background-color: transparent;
  }

  :deep(.el-menu-item.nav-item) {
    height: 48px;
    line-height: 48px;
    border-radius: 4px;
    margin-bottom: 12px;
    padding-left: 44px !important;
    color: #4d4d4d;

    &:hover {
      background-color: rgba(24, 155, 254, 0.08);
    }

    &.is-active {
      background: #189bfe;
      box-shadow: 0px 10px 18px -6px #189bfe85;
      color: #ffffff;

      .nav-label {
        color: #ffffff;
      }
    }
  }
}

.nav-item-content {
  display: flex;
  align-items: center;
  height: 100%;
}

.nav-icon {
  margin-right: 15px;
  font-size: 22px;
  color: #4d4d4d;
}

.nav-label {
  font-size: 14px;
  font-weight: 500;
  color: #4d4d4d;
}
</style>
