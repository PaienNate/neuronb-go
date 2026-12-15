<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, shallowRef, useTemplateRef, watch } from 'vue'
import { EditorState } from '@codemirror/state'
import {
  Decoration,
  type DecorationSet,
  EditorView,
  MatchDecorator,
  ViewPlugin,
  type ViewUpdate,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
  placeholder as cmPlaceholder,
} from '@codemirror/view'
import { defaultKeymap, history, historyKeymap, indentWithTab } from '@codemirror/commands'
import { HighlightStyle, bracketMatching, syntaxHighlighting } from '@codemirror/language'
import { json } from '@codemirror/lang-json'
import { tags } from '@lezer/highlight'

const modelValue = defineModel<string>({ default: '' })

const props = withDefaults(
  defineProps<{
    placeholder?: string
    minHeight?: number
  }>(),
  {
    placeholder: '',
    minHeight: 140,
  },
)

const emit = defineEmits<{
  blur: []
}>()

const containerRef = useTemplateRef<HTMLDivElement>('containerRef')
const viewRef = shallowRef<EditorView | null>(null)
const isFocused = shallowRef(false)

const jsonStatus = computed<'empty' | 'valid' | 'invalid'>(() => {
  const trimmed = (modelValue.value ?? '').trim()
  if (!trimmed) return 'empty'
  try {
    JSON.parse(trimmed)
    return 'valid'
  } catch {
    return 'invalid'
  }
})

// Highlight Neuron / MQTT V2 ${...} placeholders inside JSON strings.
const templateVarDecorator = new MatchDecorator({
  regexp: /\$\{[^}\s"]+\}/g,
  decoration: Decoration.mark({ class: 'cm-template-var' }),
})

const templateVarPlugin = ViewPlugin.fromClass(
  class {
    decorations: DecorationSet
    constructor(view: EditorView) {
      this.decorations = templateVarDecorator.createDeco(view)
    }
    update(update: ViewUpdate) {
      this.decorations = templateVarDecorator.updateDeco(update, this.decorations)
    }
  },
  {
    decorations: (v) => v.decorations,
  },
)

const neuronHighlightStyle = HighlightStyle.define([
  { tag: tags.propertyName, color: '#0b5cad', fontWeight: '500' },
  { tag: tags.string, color: '#22863a' },
  { tag: tags.number, color: '#b45309' },
  { tag: tags.bool, color: '#7c3aed', fontWeight: '500' },
  { tag: tags.null, color: '#9ca3af', fontStyle: 'italic' },
  { tag: tags.punctuation, color: '#64748b' },
  { tag: tags.brace, color: '#334155', fontWeight: '600' },
  { tag: tags.squareBracket, color: '#334155', fontWeight: '600' },
])

function buildTheme(minHeight: number) {
  return EditorView.theme({
    '&': {
      fontSize: '13px',
      fontFamily: "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', monospace",
      backgroundColor: '#ffffff',
      color: '#1f2937',
    },
    '.cm-scroller': {
      minHeight: `${minHeight}px`,
      maxHeight: '320px',
      overflow: 'auto',
      lineHeight: '1.55',
    },
    '.cm-content': {
      padding: '8px 0',
      caretColor: '#189bfe',
    },
    '.cm-line': {
      padding: '0 10px',
    },
    '.cm-gutters': {
      backgroundColor: '#f8fafc',
      color: '#94a3b8',
      borderRight: '1px solid #ebeef5',
      minWidth: '34px',
    },
    '.cm-activeLine': {
      backgroundColor: 'rgba(24, 155, 254, 0.05)',
    },
    '.cm-activeLineGutter': {
      backgroundColor: 'rgba(24, 155, 254, 0.1)',
      color: '#189bfe',
    },
    '.cm-matchingBracket': {
      backgroundColor: 'rgba(24, 155, 254, 0.18)',
      outline: '1px solid rgba(24, 155, 254, 0.45)',
    },
    '.cm-placeholder': {
      color: '#a8abb2',
      fontStyle: 'normal',
    },
    '.cm-template-var': {
      color: '#6d28d9',
      backgroundColor: '#f3e8ff',
      borderRadius: '3px',
      padding: '0 2px',
      fontWeight: '600',
    },
    '&.cm-focused': {
      outline: 'none',
    },
  })
}

function handleFormat() {
  const trimmed = (modelValue.value ?? '').trim()
  if (!trimmed) return
  try {
    const formatted = JSON.stringify(JSON.parse(trimmed), null, 2)
    modelValue.value = formatted
  } catch {
    // keep invalid content untouched
  }
}

onMounted(() => {
  if (!containerRef.value) return
  const state = EditorState.create({
    doc: modelValue.value ?? '',
    extensions: [
      lineNumbers(),
      highlightActiveLine(),
      highlightActiveLineGutter(),
      history(),
      bracketMatching(),
      json(),
      syntaxHighlighting(neuronHighlightStyle),
      templateVarPlugin,
      EditorView.lineWrapping,
      keymap.of([indentWithTab, ...defaultKeymap, ...historyKeymap]),
      cmPlaceholder(props.placeholder),
      buildTheme(props.minHeight),
      EditorView.updateListener.of((update) => {
        if (update.docChanged) {
          const next = update.state.doc.toString()
          if (next !== modelValue.value) {
            modelValue.value = next
          }
        }
        if (update.focusChanged) {
          isFocused.value = update.view.hasFocus
          if (!update.view.hasFocus) {
            emit('blur')
          }
        }
      }),
    ],
  })
  viewRef.value = new EditorView({
    state,
    parent: containerRef.value,
  })
})

watch(modelValue, (next) => {
  const view = viewRef.value
  if (!view) return
  const normalized = next ?? ''
  const current = view.state.doc.toString()
  if (normalized !== current) {
    view.dispatch({
      changes: { from: 0, to: current.length, insert: normalized },
    })
  }
})

onBeforeUnmount(() => {
  viewRef.value?.destroy()
  viewRef.value = null
})
</script>

<template>
  <div class="json-code-editor" :class="{ 'is-focused': isFocused, 'is-invalid': jsonStatus === 'invalid' }">
    <div class="editor-toolbar">
      <span class="toolbar-lang">JSON</span>
      <div class="toolbar-right">
        <span v-if="jsonStatus === 'valid'" class="status-badge valid">{{ $t('common.jsonValid') }}</span>
        <span v-else-if="jsonStatus === 'invalid'" class="status-badge invalid">
          {{ $t('common.jsonInvalid') }}
        </span>
        <el-button
          size="small"
          link
          type="primary"
          :disabled="jsonStatus !== 'valid'"
          @click="handleFormat"
        >
          {{ $t('common.formatJson') }}
        </el-button>
      </div>
    </div>
    <div ref="containerRef" class="editor-mount" />
  </div>
</template>

<style lang="scss" scoped>
.json-code-editor {
  width: 100%;
  border: 1px solid #dcdfe6;
  border-radius: 4px;
  overflow: hidden;
  background-color: #ffffff;
  transition: border-color 0.2s;

  &:hover {
    border-color: #c0c4cc;
  }

  &.is-focused {
    border-color: #189bfe;
  }

  &.is-invalid {
    border-color: #f56c6c;
  }
}

.editor-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 2px 10px;
  background-color: #f8fafc;
  border-bottom: 1px solid #ebeef5;
  font-size: 12px;
  line-height: 24px;
}

.toolbar-lang {
  font-weight: 600;
  color: #64748b;
  letter-spacing: 0.4px;
}

.toolbar-right {
  display: flex;
  align-items: center;
  gap: 10px;
}

.status-badge {
  font-size: 11px;

  &.valid {
    color: #16a34a;
  }

  &.invalid {
    color: #ef4444;
  }
}

.editor-mount {
  width: 100%;
}
</style>
