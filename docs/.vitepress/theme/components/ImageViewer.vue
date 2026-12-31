<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref, watch } from 'vue'
import { onContentUpdated, useRoute } from 'vitepress'

interface Point {
  x: number
  y: number
}

const visible = ref(false)
const src = ref('')
const alt = ref('')
const scale = ref(1)
const tx = ref(0)
const ty = ref(0)
const fitScale = ref(1)
const naturalW = ref(0)
const naturalH = ref(0)

const overlay = ref<HTMLElement | null>(null)
const stage = ref<HTMLElement | null>(null)
const imgEl = ref<HTMLImageElement | null>(null)
const closeButton = ref<HTMLButtonElement | null>(null)

let trigger: HTMLElement | null = null
let bodyOverflow = ''
let dragged = false
let downOnBackground = false
let pinch: { distance: number; mid: Point; scale: number; tx: number; ty: number } | null = null
const pointers = new Map<number, Point>()

const MIN_SCALE = 0.2
const MAX_SCALE = 8

const zoomPercent = computed(() => `${Math.round(scale.value * 100)}%`)

function applyTransform(): void {
  if (!imgEl.value) return
  imgEl.value.style.transform =
    `translate(calc(-50% + ${tx.value}px), calc(-50% + ${ty.value}px)) scale(${scale.value})`
}

watch([scale, tx, ty], () => applyTransform(), { flush: 'post' })

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value))
}

function isEligible(target: EventTarget | null): target is HTMLImageElement {
  if (!(target instanceof HTMLImageElement)) return false
  if (target.hasAttribute('data-no-viewer')) return false
  if (target.closest('.VPHero, .VPNav, .VPSidebar, .VPFooter, .dsb-viewer')) return false
  return Boolean(target.closest('.vp-doc'))
}

function prepareImage(image: HTMLImageElement): void {
  if (!isEligible(image)) return
  if (!image.hasAttribute('tabindex')) image.setAttribute('tabindex', '0')
  if (!image.hasAttribute('role')) image.setAttribute('role', 'button')
  if (!image.hasAttribute('aria-label')) {
    const alt = image.getAttribute('alt')?.trim()
    image.setAttribute('aria-label', alt ? `放大查看：${alt}` : '放大查看图片')
  }
}

function scanImages(): void {
  document.querySelectorAll<HTMLImageElement>('.vp-doc img').forEach(prepareImage)
}

const route = useRoute()
watch(
  () => route.path,
  () => close()
)

function updateBaseMetrics(): { vw: number; vh: number } {
  const vw = window.innerWidth
  const vh = window.innerHeight
  const el = imgEl.value
  const w = el?.naturalWidth || naturalW.value || 1120
  const h = el?.naturalHeight || naturalH.value || 600
  naturalW.value = w
  naturalH.value = h
  fitScale.value = clamp(Math.min((vw - 48) / w, (vh - 140) / h), MIN_SCALE, 1.5)
  return { vw, vh }
}

async function open(image: HTMLImageElement): Promise<void> {
  trigger = image
  if (!image.hasAttribute('tabindex')) image.setAttribute('tabindex', '-1')
  src.value = image.currentSrc || image.src
  alt.value = image.alt || '图片'
  visible.value = true
  pointers.clear()
  pinch = null
  dragged = false
  bodyOverflow = document.body.style.overflow
  document.body.style.overflow = 'hidden'
  await nextTick()
  updateBaseMetrics()
  scale.value = fitScale.value
  tx.value = 0
  ty.value = 0
  applyTransform()
  closeButton.value?.focus()
}

function close(): void {
  if (!visible.value) return
  visible.value = false
  pointers.clear()
  pinch = null
  document.body.style.overflow = bodyOverflow
  const target = trigger
  trigger = null
  nextTick(() => target?.focus())
}

function onClick(event: MouseEvent): void {
  const image = isEligible(event.target) ? event.target : null
  if (image) {
    event.preventDefault()
    void open(image)
  }
}

function zoomAt(nextScale: number, clientX: number, clientY: number): void {
  const rect = stage.value?.getBoundingClientRect()
  const centerX = rect ? rect.left + rect.width / 2 : window.innerWidth / 2
  const centerY = rect ? rect.top + rect.height / 2 : window.innerHeight / 2
  const before = scale.value
  const after = clamp(nextScale, MIN_SCALE, MAX_SCALE)
  const px = clientX - centerX
  const py = clientY - centerY
  const ratio = after / before
  tx.value = px - (px - tx.value) * ratio
  ty.value = py - (py - ty.value) * ratio
  scale.value = after
}

function onWheel(event: WheelEvent): void {
  if (!visible.value) return
  event.preventDefault()
  const factor = event.deltaY < 0 ? 1.15 : 1 / 1.15
  zoomAt(scale.value * factor, event.clientX, event.clientY)
}

function onDoubleClick(event: MouseEvent): void {
  if (!visible.value) return
  event.preventDefault()
  if (scale.value < fitScale.value * 1.5) {
    scale.value = clamp(fitScale.value * 2, MIN_SCALE, MAX_SCALE)
  } else {
    fit()
  }
}

function zoomBy(factor: number): void {
  const rect = stage.value?.getBoundingClientRect()
  const cx = rect ? rect.left + rect.width / 2 : window.innerWidth / 2
  const cy = rect ? rect.top + rect.height / 2 : window.innerHeight / 2
  zoomAt(scale.value * factor, cx, cy)
}

function resetOriginal(): void {
  scale.value = 1
  tx.value = 0
  ty.value = 0
}

function fit(): void {
  updateBaseMetrics()
  scale.value = fitScale.value
  tx.value = 0
  ty.value = 0
}

function distance(a: Point, b: Point): number {
  return Math.hypot(a.x - b.x, a.y - b.y)
}

function midpoint(a: Point, b: Point): Point {
  return { x: (a.x + b.x) / 2, y: (a.y + b.y) / 2 }
}

function onPointerDown(event: PointerEvent): void {
  if (!visible.value || (event.button !== 0 && event.pointerType === 'mouse')) return
  pointers.set(event.pointerId, { x: event.clientX, y: event.clientY })
  dragged = false
  downOnBackground = event.target === stage.value
  try {
    stage.value?.setPointerCapture?.(event.pointerId)
  } catch {
    // 指针已释放或为合成事件时忽略捕获失败
  }
  if (pointers.size === 2) {
    const [a, b] = Array.from(pointers.values())
    pinch = {
      distance: Math.max(1, distance(a, b)),
      mid: midpoint(a, b),
      scale: scale.value,
      tx: tx.value,
      ty: ty.value
    }
  }
}

function onPointerMove(event: PointerEvent): void {
  if (!pointers.has(event.pointerId)) return
  const previous = pointers.get(event.pointerId)!
  const current = { x: event.clientX, y: event.clientY }
  pointers.set(event.pointerId, current)
  if (Math.hypot(current.x - previous.x, current.y - previous.y) > 2) dragged = true

  if (pointers.size >= 2 && pinch) {
    const [a, b] = Array.from(pointers.values())
    const dist = Math.max(1, distance(a, b))
    const mid = midpoint(a, b)
    const ratio = dist / pinch.distance
    scale.value = clamp(pinch.scale * ratio, MIN_SCALE, MAX_SCALE)
    tx.value = pinch.tx + (mid.x - pinch.mid.x)
    ty.value = pinch.ty + (mid.y - pinch.mid.y)
    return
  }

  if (pointers.size === 1) {
    tx.value += current.x - previous.x
    ty.value += current.y - previous.y
  }
}

function onPointerUp(event: PointerEvent): void {
  if (!pointers.has(event.pointerId)) return
  pointers.delete(event.pointerId)
  if (pointers.size < 2) pinch = null
}

function onStageClick(event: MouseEvent): void {
  if (event.target === stage.value && downOnBackground && !dragged) close()
}

function onKeydown(event: KeyboardEvent): void {
  if (!visible.value) {
    if ((event.key === 'Enter' || event.key === ' ') && isEligible(event.target)) {
      event.preventDefault()
      void open(event.target)
    }
    return
  }
  if (event.key === 'Escape') {
    event.preventDefault()
    close()
    return
  }
  if (event.key === '+' || event.key === '=') {
    event.preventDefault()
    zoomBy(1.2)
    return
  }
  if (event.key === '-') {
    event.preventDefault()
    zoomBy(1 / 1.2)
    return
  }
  if (event.key === 'Tab') {
    const buttons = overlay.value?.querySelectorAll<HTMLButtonElement>('button')
    if (!buttons?.length) return
    const first = buttons[0]
    const last = buttons[buttons.length - 1]
    if (event.shiftKey && document.activeElement === first) {
      event.preventDefault()
      last.focus()
    } else if (!event.shiftKey && document.activeElement === last) {
      event.preventDefault()
      first.focus()
    }
  }
}

function onResize(): void {
  if (!visible.value) return
  updateBaseMetrics()
}

onMounted(() => {
  scanImages()
  document.addEventListener('click', onClick, true)
  window.addEventListener('keydown', onKeydown)
  window.addEventListener('resize', onResize)
})

onContentUpdated(() => {
  scanImages()
})

onUnmounted(() => {
  document.removeEventListener('click', onClick, true)
  window.removeEventListener('keydown', onKeydown)
  window.removeEventListener('resize', onResize)
  document.body.style.overflow = bodyOverflow
})
</script>

<template>
  <Teleport to="body">
    <div
      v-if="visible"
      ref="overlay"
      class="dsb-viewer"
      role="dialog"
      aria-modal="true"
      aria-label="图片放大查看器"
      @click.self="close"
      @wheel.prevent="onWheel"
    >
      <div class="dsb-viewer__toolbar" @click.stop>
        <span class="dsb-viewer__title" :title="alt">{{ alt }}</span>
        <div class="dsb-viewer__actions">
          <button type="button" aria-label="缩小" title="缩小 (-)" @click="zoomBy(1 / 1.2)">−</button>
          <span class="dsb-viewer__percent" aria-live="polite">{{ zoomPercent }}</span>
          <button type="button" aria-label="放大" title="放大 (+)" @click="zoomBy(1.2)">+</button>
          <button type="button" aria-label="恢复原始尺寸" title="原始尺寸" @click="resetOriginal">1:1</button>
          <button type="button" aria-label="适配屏幕" title="适配屏幕" @click="fit">适配</button>
          <button ref="closeButton" type="button" class="dsb-viewer__close" aria-label="关闭图片查看器" title="关闭 (ESC)" @click="close">✕</button>
        </div>
      </div>
      <div
        ref="stage"
        class="dsb-viewer__stage"
        @pointerdown="onPointerDown"
        @pointermove="onPointerMove"
        @pointerup="onPointerUp"
        @pointercancel="onPointerUp"
        @dblclick.prevent="onDoubleClick"
        @click="onStageClick"
      >
        <img
          ref="imgEl"
          class="dsb-viewer__img"
          :src="src"
          :alt="alt"
          draggable="false"
          @click.stop
        />
      </div>
      <div class="dsb-viewer__hint">滚轮 / 双指缩放 · 拖拽平移 · 双击切换 · ESC 关闭</div>
    </div>
  </Teleport>
</template>
