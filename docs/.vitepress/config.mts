import { defineConfig } from 'vitepress'

export default defineConfig({
  base: '/data-sync-bus/',
  lang: 'zh-CN',
  title: 'data-sync-bus',
  description: '业务变更总线（Spring Boot Starter）：数据同步与消息通知共用的事务内 outbox、可靠投递与消费端组件',
  cleanUrls: false,
  lastUpdated: true,
  ignoreDeadLinks: false,
  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/data-sync-bus/logo.svg' }],
    ['meta', { name: 'theme-color', content: '#2563eb' }],
    ['meta', { name: 'author', content: 'yuan686' }],
    ['meta', { property: 'og:title', content: 'data-sync-bus 文档' }],
    ['meta', { property: 'og:description', content: '数据同步与消息通知共用的业务变更总线：机制原理、快速上手、接入与扩展指南' }]
  ],
  themeConfig: {
    logo: '/logo.svg',
    siteTitle: 'data-sync-bus',
    nav: [
      { text: '指南', link: '/guide/overview', activeMatch: '^/guide/(overview|architecture|quick-start)' },
      {
        text: '核心模块',
        activeMatch: '^/guide/(protocol|producer|consumer|notification)',
        items: [
          { text: '公共契约与线协议', link: '/guide/protocol' },
          { text: '生产端 Starter', link: '/guide/producer' },
          { text: '消费端 Starter', link: '/guide/consumer' },
          { text: '可靠通知 Starter', link: '/guide/notification' }
        ]
      },
      { text: '扩展开发', link: '/guide/extension', activeMatch: '^/guide/extension' },
      { text: '部署运维', link: '/guide/operations', activeMatch: '^/guide/operations' },
      {
        text: '更多',
        items: [
          { text: '常见问题 FAQ', link: '/guide/faq' },
          { text: '构建、测试与贡献', link: '/guide/contributing' },
          { text: '示例 API 文档', link: '/api/data-sync-example-producer/' }
        ]
      },
      {
        text: 'v1.0.4',
        items: [
          { text: 'GitHub 仓库', link: 'https://github.com/yuan686/data-sync-bus' },
          { text: 'Issues', link: 'https://github.com/yuan686/data-sync-bus/issues' },
          { text: 'Maven Central', link: 'https://central.sonatype.com/namespace/io.github.yuan686' }
        ]
      }
    ],
    sidebar: {
      '/guide/': [
        {
          text: '开始',
          items: [
            { text: '项目总览', link: '/guide/overview' },
            { text: '架构与设计原理', link: '/guide/architecture' },
            { text: '快速上手（运行示例）', link: '/guide/quick-start' }
          ]
        },
        {
          text: '核心模块',
          items: [
            { text: '公共契约与线协议', link: '/guide/protocol' },
            { text: '生产端 Starter', link: '/guide/producer' },
            { text: '消费端 Starter', link: '/guide/consumer' },
            { text: '可靠通知 Starter', link: '/guide/notification' }
          ]
        },
        {
          text: '进阶',
          items: [
            { text: '扩展开发指南', link: '/guide/extension' },
            { text: '部署与运维', link: '/guide/operations' },
            { text: '常见问题 FAQ', link: '/guide/faq' },
            { text: '构建、测试与贡献', link: '/guide/contributing' }
          ]
        }
      ],
      '/api/': [
        {
          text: '示例 API 文档',
          items: [
            { text: '生产端示例', link: '/api/data-sync-example-producer/' },
            { text: '生产者 - 商品接口', link: '/api/data-sync-example-producer/product' },
            { text: '生产者 - 商品详情接口', link: '/api/data-sync-example-producer/product-detail' },
            { text: '生产者 - 手动重发接口', link: '/api/data-sync-example-producer/republish' },
            { text: '消费端示例', link: '/api/data-sync-example-consumer/' },
            { text: '消费者 - 商品镜像接口', link: '/api/data-sync-example-consumer/product' },
            { text: '消费者 - 商品详情镜像接口', link: '/api/data-sync-example-consumer/product-detail' }
          ]
        }
      ]
    },
    search: {
      provider: 'local',
      options: {
        translations: {
          button: {
            buttonText: '搜索文档',
            buttonAriaLabel: '搜索文档'
          },
          modal: {
            noResultsText: '没有找到相关结果',
            resetButtonTitle: '清除查询条件',
            footer: {
              selectText: '选择',
              navigateText: '切换',
              closeText: '关闭'
            }
          }
        }
      }
    },
    outline: {
      level: [2, 3],
      label: '本页目录'
    },
    docFooter: {
      prev: '上一篇',
      next: '下一篇'
    },
    editLink: {
      pattern: 'https://github.com/yuan686/data-sync-bus/edit/master/docs/:path',
      text: '在 GitHub 上编辑此页'
    },
    lastUpdated: {
      text: '最后更新于',
      formatOptions: { dateStyle: 'short', timeStyle: 'short' }
    },
    footer: {
      message: '基于 Apache License 2.0 发布',
      copyright: 'Copyright © 2024-present yuan686'
    }
  }
})
