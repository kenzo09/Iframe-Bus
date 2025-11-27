/* eslint-disable no-console */

const MessageTypes = Object.freeze({
  PUB_SUB: 'pub-sub',
  REQUEST: 'request',
  REPLY: 'reply'
})

export class IframeBus {
  constructor(sourceId, { allowedOrigins = [window.location.origin], debug = false } = {}) {
    this.sourceId = sourceId
    this.allowedOrigins = allowedOrigins
    this.debug = debug
    this.isIframe = window.self !== window.top

    this.subscribers = new Map()
    this.replyHandlers = new Map()
    this.pendingRequests = new Map()

    window.addEventListener('message', this._onMessage.bind(this))
    this._log('initialized')
  }

  _log(...args) {
    if (this.debug) {
      console.log(`[IframeBus (${this.sourceId})]`, ...args)
    }
  }

  _generateId() {
    return Math.random().toString(36).slice(2) + Date.now().toString(36)
  }

  _generateMessage(topic, messageType, payload = {}, meta = {}) {
    return {
      $iframeBusMessage: true,
      topic,
      payload,
      meta: {
        messageType,
        sourceId: this.sourceId,
        messageId: this._generateId(),
        timestamp: Date.now(),
        ...meta
      }
    }
  }

  _onMessage(event) {
    const { data, origin, source } = event

    if (!this.allowedOrigins.includes(origin)) {
      this._log('Origin not allowed:', origin)
      return
    }

    if (!data?.$iframeBusMessage) return

    const { topic, payload, meta } = data

    if (!this.isIframe && source !== window) {
      this._emitBroadcast(data, source)
    }

    const { messageType } = meta

    if (messageType === MessageTypes.PUB_SUB) {
      if (!this.subscribers.has(topic)) return

      const callbacks = this.subscribers.get(topic)
      callbacks.forEach(callback => callback(payload, meta))

      return
    }

    if (messageType === MessageTypes.REQUEST) {
      if (!this.replyHandlers.has(topic)) return

      const replyCallback = this.replyHandlers.get(topic)
      const responsePromise = replyCallback(payload, meta)

      if (typeof responsePromise === 'undefined') return

      Promise.resolve(responsePromise).then((response) => {
        const replyMessage = this._generateMessage(topic, MessageTypes.REPLY, response, { replyTo: meta.messageId })
        source.postMessage(replyMessage, '*')
      })

      return
    }

    if (messageType === MessageTypes.REPLY) {
      if (!this.pendingRequests.has(meta.replyTo)) return

      const { resolve, timeout } = this.pendingRequests.get(meta.replyTo)
      clearTimeout(timeout)
      this.pendingRequests.delete(meta.replyTo)
      resolve(payload, meta)
    }
  }

  _emit(message) {
    if (this.isIframe) {
      window.parent.postMessage(message, '*')
      return
    }

    for (const iframe of document.querySelectorAll('iframe[data-iframe-bus]')) {
      iframe.contentWindow.postMessage(message, '*')
    }
  }

  _emitBroadcast(message, origin) {
    for (const iframe of document.querySelectorAll('iframe[data-iframe-bus]')) {
      if (iframe.contentWindow && iframe.contentWindow !== origin) {
        iframe.contentWindow.postMessage(message, '*')
      }
    }
  }

  subscribe(topic, callback) {
    if (!this.subscribers.has(topic)) this.subscribers.set(topic, [])

    this.subscribers.get(topic).push(callback)
    this._log(`subscribed to topic ${topic}`)
  }

  once(topic, callback) {
    if (!this.subscribers.has(topic)) this.subscribers.set(topic, [])

    const closure = (...args) => {
      callback(...args)
      this.unsubscribe(topic, closure)
    }

    this.subscribers.get(topic).push(closure)
    this._log(`subscribed (once) to topic ${topic}`)
  }

  unsubscribe(topic, callback) {
    if (this.subscribers.has(topic)) {
      const updated = this.subscribers.get(topic).filter(cb => cb !== callback)
      this.subscribers.set(topic, updated)
      this._log(`unsubscribed from topic ${topic}`)
    }
  }

  publish(topic, payload = {}) {
    const message = this._generateMessage(topic, MessageTypes.PUB_SUB, payload)
    this._emit(message)
    this._log(`published to topic ${topic}`, message.payload)
  }

  request(topic, payload = {}, { timeoutMs = 5000 } = {}) {
    const message = this._generateMessage(topic, MessageTypes.REQUEST, payload)

    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        this.pendingRequests.delete(message.meta.messageId)
        reject(new Error(`Timeout waiting for response from "${topic}"`))
      }, timeoutMs)

      this.pendingRequests.set(message.meta.messageId, { resolve, reject, timeout })
      this._emit(message)
    })
  }

  reply(topic, callback) {
    this.replyHandlers.set(topic, callback)
    this._log(`reply registered for topic ${topic}`)
  }
}
