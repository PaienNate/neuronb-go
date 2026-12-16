import { createRouter, createWebHashHistory, type RouteRecordRaw } from 'vue-router'
import LayoutView from '@/views/LayoutView.vue'

const routes: RouteRecordRaw[] = [
  {
    path: '/',
    redirect: '/configuration/north-driver',
  },
  {
    path: '/monitoring/data',
    component: LayoutView,
    meta: { titleKey: 'monitoring.dataMonitoring' },
    children: [
      {
        path: '',
        name: 'DataMonitoring',
        component: () => import('@/views/DataMonitoringView.vue'),
        meta: { hiddenBreadcrumb: true },
      },
    ],
  },
  {
    path: '/configuration/north-driver',
    component: LayoutView,
    meta: { titleKey: 'config.northAppSetup' },
    children: [
      {
        path: '',
        name: 'NorthDriver',
        component: () => import('@/views/NorthAppsView.vue'),
        meta: { hiddenBreadcrumb: true },
      },
      {
        path: 'config/:node',
        name: 'NorthDriverConfig',
        component: () => import('@/views/NorthAppConfigView.vue'),
        meta: { titleKey: 'config.appConfig' },
      },
      {
        path: ':node/:plugin',
        name: 'NorthDriverGroup',
        component: () => import('@/views/NorthAppGroupsView.vue'),
        meta: { titleKey: 'config.groupList' },
      },
    ],
  },
  {
    path: '/configuration/plugin',
    component: LayoutView,
    meta: { titleKey: 'config.pluginList' },
    children: [
      {
        path: '',
        name: 'PluginList',
        component: () => import('@/views/PluginsView.vue'),
        meta: { hiddenBreadcrumb: true },
      },
    ],
  },
]

export const router = createRouter({
  history: createWebHashHistory(),
  routes,
})
