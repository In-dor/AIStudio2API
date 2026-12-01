import type { Model, ServiceConfig } from '@/types'

// hiddenModels 返回 HIDE_MODELS 中的模型 ID，与服务端一致去掉 models/ 前缀
export function hiddenModels(value?: string | null): Set<string> {
  return new Set(
    (value ?? '')
      .split(',')
      .map((id) => id.trim().replace(/^models\//, ''))
      .filter(Boolean),
  )
}

// modelMethods 返回模型支持的方法列表，兼容服务端或缓存返回 null/undefined 的情形
export function modelMethods(model: Pick<Model, 'methods'> | null | undefined): string[] {
  return Array.isArray(model?.methods) ? model.methods : []
}

// normalizeModel 规整接口或事件流返回的模型条目，确保 methods 恒为数组
export function normalizeModel(model: Model): Model {
  return Array.isArray(model.methods) ? model : { ...model, methods: [] }
}

// normalizeModels 规整模型列表，确保每个条目的 methods 恒为数组
export function normalizeModels(models: readonly Model[] | null | undefined): Model[] {
  return Array.isArray(models) ? models.map(normalizeModel) : []
}

// buildChatModel 判断模型是否为经 Build 写代码助手回答的 -build 模型，按模型 ID 的 -build 后缀判断
export function buildChatModel(model: Pick<Model, 'id'>): boolean {
  return model.id.endsWith('-build')
}

// apiVisible 判断模型是否在公开 API 中提供：没有在模型目录中隐藏，-build 模型另需打开 Build 对话模型
export function apiVisible(model: Pick<Model, 'id'>, config: ServiceConfig | null): boolean {
  if (config === null) return true
  if (buildChatModel(model) && !config.build_chat_models) return false
  return !hiddenModels(config.hide_models).has(model.id)
}
