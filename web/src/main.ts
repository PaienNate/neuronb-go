import { createApp } from 'vue'
import 'element-plus/es/components/base/style/css'
import 'element-plus/es/components/message/style/css'
import 'element-plus/es/components/message-box/style/css'
import '@/styles/theme.scss'

import App from './App.vue'
import { router } from './router'
import { i18n } from './i18n'
import { initApiClient } from './api/client'

initApiClient()

const app = createApp(App)
app.use(router)
app.use(i18n)
app.mount('#app')
