<script setup lang="ts">
import { Menu, Expand } from '@element-plus/icons-vue'

const mode = defineModel<'card' | 'list'>({ required: true })
</script>

<template>
  <el-radio-group v-model="mode" class="view-switch">
    <el-radio-button value="list">
      <el-icon class="switch-icon"><Expand /></el-icon>
    </el-radio-button>
    <el-radio-button value="card">
      <el-icon class="switch-icon"><Menu /></el-icon>
    </el-radio-button>
  </el-radio-group>
</template>

<style lang="scss" scoped>
.view-switch {
  :deep(.el-radio-button__inner) {
    padding: 7px 12px;
    display: inline-flex;
    align-items: center;
  }

  :deep(.is-active .el-radio-button__inner) {
    color: #189bfe;
    background-color: rgba(24, 155, 254, 0.1);
    border-color: #bae1ff;
    box-shadow: -1px 0 0 0 #bae1ff;
  }
}

.switch-icon {
  font-size: 16px;
}
</style>
