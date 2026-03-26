/**
 * 钉钉连接器
 * 
 * 使用钉钉官方 Node.js SDK 的 Stream 长连接接收消息
 * 
 * 参考：
 * - https://open.dingtalk.com/developer/node-sdk
 * - https://open.dingtalk.com/document/app/bot-callback-event
 */

import * as fs from 'fs';
import * as path from 'path';
import crypto from 'crypto';
import type {
  Connector,
  ConnectorConfig,
  HealthStatus,
  GatewayMessage,
} from '../../../types/connector';
import { getErrorMessage } from '../../../shared/utils/error-handler';
import { safeJsonParse } from '../../../shared/utils/json-utils';
import { ensureDirectoryExists } from '../../../shared/utils/fs-utils';
import type { ConnectorManager } from '../connector-manager';
import { SystemConfigStore } from '../../database/system-config-store';
import { broadcastPendingCount } from '../../ipc/connector-handler';

/**
 * 钉钉连接器配置
 */
export interface DingtalkConnectorConfig extends ConnectorConfig {
  clientId: string;        // 应用 Client ID
  clientSecret: string;    // 应用 Client Secret
  appKey?: string;         // 旧版兼容：AppKey
  appSecret?: string;      // 旧版兼容：AppSecret
}

/**
 * 钉钉消息内容
 */
export interface DingtalkIncomingMessage {
  messageId: string;
  timestamp: number;
  sender: {
    id: string;
    name: string;
    staffId?: string;      // 员工ID
    senderNick?: string;   // 发送者昵称
  };
  conversation: {
    id: string;
    type: 'group' | 'p2p';  // 群组或单聊
    title?: string;         // 群名称或用户名称
    webhookUrl?: string;    // 群机器人 webhook URL
  };
  content: {
    type: 'text' | 'image' | 'file' | 'markdown' | 'link' | 'actionCard';
    text: string;
    // 图片相关
    imageKey?: string;
    imagePath?: string;
    // 文件相关
    fileKey?: string;
    filePath?: string;
    fileName?: string;
  };
  mentions?: {
    isBotMentioned: boolean;
    mentionList: Array<{
      id: string;
      name: string;
    }>;
  };
  systemContext?: string;
  raw: any;
}

export class DingtalkConnector implements Connector {
  readonly id = 'dingtalk' as const;
  readonly name = '钉钉';
  readonly version = '1.0.0';
  
  private connectorConfig!: DingtalkConnectorConfig;
  private connectorManager: ConnectorManager;
  private isStarted: boolean = false;
  
  // 消息去重
  private processedMessages: Set<string> = new Set();
  private readonly MAX_PROCESSED_MESSAGES = 1000;
  
  // 基于内容的去重
  private recentMessages: Map<string, number> = new Map();
  private readonly MESSAGE_DEDUP_WINDOW = 5000;
  
  // Stream 客户端
  private streamClient?: any;
  
  // 机器人自身信息
  private botInfo?: {
    botUserId: string;
    botCorpId?: string;
  };
  
  // 用户名缓存
  private userNameCache: Map<string, string> = new Map();
  
  constructor(connectorManager: ConnectorManager) {
    this.connectorManager = connectorManager;
  }
  
  // ========== 配置管理 ==========
  config = {
    load: async (): Promise<DingtalkConnectorConfig | null> => {
      const store = SystemConfigStore.getInstance();
      const result = store.getConnectorConfig('dingtalk');
      
      if (!result) {
        return null;
      }
      
      return {
        ...result.config,
        enabled: result.enabled,
      } as DingtalkConnectorConfig;
    },
    
    save: async (config: DingtalkConnectorConfig): Promise<void> => {
      const store = SystemConfigStore.getInstance();
      store.saveConnectorConfig('dingtalk', '钉钉', config, false);
    },
    
    validate: (config: DingtalkConnectorConfig): boolean => {
      // 优先使用 clientId/clientSecret（新版），兼容 appKey/appSecret（旧版）
      return !!(config.clientId && config.clientSecret) || !!(config.appKey && config.appSecret);
    },
  };
  
  // ========== 生命周期 ==========
  
  async initialize(config: DingtalkConnectorConfig): Promise<void> {
    this.connectorConfig = config;
    console.log('[DingtalkConnector] 📍 初始化钉钉连接器...');
    
    // 动态导入钉钉 SDK
    try {
      const { default: DingtalkSDK } = await import('@dingtalk/sdk');
      
      // 初始化 StreamClient
      this.streamClient = new DingtalkSDK.StreamClient({
        clientId: config.clientId || config.appKey,
        clientSecret: config.clientSecret || config.appSecret,
        loggerLevel: DingtalkSDK.LoggerLevel.info,
      });
      
      console.log('[DingtalkConnector] ✅ 钉钉 StreamClient 初始化成功');
    } catch (error) {
      console.error('[DingtalkConnector] ❌ 钉钉 SDK 导入失败:', error);
      throw new Error('钉钉 SDK 初始化失败，请确保已安装 @dingtalk/sdk');
    }
  }
  
  async start(): Promise<void> {
    if (this.isStarted) {
      console.log('[DingtalkConnector] ⚠️ 连接器已启动，跳过重复启动');
      return;
    }
    
    console.log('[DingtalkConnector] 🚀 开始启动钉钉连接器...');
    this.isStarted = true;
    
    // 获取机器人信息
    this.fetchBotInfo();
    
    // 注册事件处理器
    this.registerEventHandlers();
    
    // 启动 Stream 连接
    try {
      await this.streamClient.start();
      console.log('[DingtalkConnector] ✅ 钉钉 Stream 连接已启动');
    } catch (error) {
      console.error('[DingtalkConnector] ❌ 启动 Stream 连接失败:', error);
      this.isStarted = false;
      throw error;
    }
  }
  
  async stop(): Promise<void> {
    if (!this.isStarted) {
      return;
    }
    
    console.log('[DingtalkConnector] ⏹️ 正在停止钉钉连接器...');
    
    try {
      if (this.streamClient) {
        this.streamClient.close?.();
        this.streamClient = undefined;
      }
    } catch (error) {
      console.error('[DingtalkConnector] ❌ 关闭 Stream 连接失败:', error);
    }
    
    this.isStarted = false;
    console.log('[DingtalkConnector] ✅ 钉钉连接器已停止');
  }
  
  async healthCheck(): Promise<HealthStatus> {
    if (this.isStarted && this.streamClient) {
      return {
        status: 'healthy',
        message: '连接正常',
      };
    }
    
    return {
      status: 'unhealthy',
      message: this.streamClient ? '连接器未完全启动' : 'Stream 未连接',
    };
  }
  
  // ========== 私有方法 ==========
  
  /**
   * 获取临时上传目录
   */
  private getTempUploadDir(): string {
    const store = SystemConfigStore.getInstance();
    const settings = store.getWorkspaceSettings();
    const tempDir = path.join(settings.workspaceDir, '.deepbot', 'temp', 'uploads');
    ensureDirectoryExists(tempDir);
    return tempDir;
  }
  
  /**
   * 获取机器人信息
   */
  private async fetchBotInfo(): Promise<void> {
    try {
      // 通过 API 获取机器人信息
      const token = await this.getAccessToken();
      if (!token) return;
      
      // 调用钉钉 API 获取机器人信息
      const response = await fetch('https://oapi.dingtalk.com/robot/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      
      // 机器人信息获取是可选的，不影响主流程
      console.log('[DingtalkConnector] ℹ️ 机器人信息获取完成');
    } catch (error) {
      console.warn('[DingtalkConnector] ⚠️ 获取机器人信息失败:', getErrorMessage(error));
    }
  }
  
  /**
   * 获取 access_token
   */
  private async getAccessToken(): Promise<string | null> {
    try {
      const clientId = this.connectorConfig.clientId || this.connectorConfig.appKey;
      const clientSecret = this.connectorConfig.clientSecret || this.connectorConfig.appSecret;
      
      const response = await fetch(
        `https://api.dingtalk.com/v1.0/oauth2/accessToken`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            appKey: clientId,
            appSecret: clientSecret,
          }),
        }
      );
      
      const data = await response.json() as any;
      if (data.accessToken) {
        return data.accessToken;
      }
      
      console.warn('[DingtalkConnector] ⚠️ 获取 access_token 失败:', data);
      return null;
    } catch (error) {
      console.error('[DingtalkConnector] ❌ 获取 access_token 异常:', error);
      return null;
    }
  }
  
  /**
   * 注册事件处理器
   */
  private registerEventHandlers(): void {
    if (!this.streamClient) {
      console.error('[DingtalkConnector] ❌ StreamClient 未初始化');
      return;
    }
    
    // 注册消息接收事件
    this.streamClient.registerCallbackListener('im.message.receive', async (event: any) => {
      console.log('[DingtalkConnector] 📨 收到钉钉消息:', JSON.stringify(event).substring(0, 500));
      
      try {
        await this.handleIncomingMessage(event);
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 处理消息失败:', error);
      }
    });
    
    console.log('[DingtalkConnector] ✅ 事件处理器注册完成');
  }
  
  /**
   * 处理接收到的消息
   */
  private async handleIncomingMessage(event: any): Promise<void> {
    // 解析消息
    const messageType = event.msgType || event.messageType;
    const content = safeJsonParse(event.content, {});
    const senderId = event.senderStaffId || event.senderId || event.sender;
    const conversationId = event.conversationId;
    const messageId = event.messageId || event.msgId;
    
    // 基础消息对象
    const dingtalkMessage: DingtalkIncomingMessage = {
      messageId,
      timestamp: Date.now(),
      sender: {
        id: senderId,
        name: await this.fetchUserName(senderId),
        staffId: event.senderStaffId,
        senderNick: event.senderNick,
      },
      conversation: {
        id: conversationId,
        type: event.conversationType === '1' ? 'p2p' : 'group',  // 1=单聊，2=群聊
        title: event.conversationTitle,
        webhookUrl: event.webhookUrl,
      },
      content: {
        type: this.mapMessageType(messageType),
        text: this.extractText(content, messageType),
      },
      mentions: {
        isBotMentioned: event.isAt || false,
        mentionList: event.mentionedList || [],
      },
      raw: event,
    };
    
    // 消息去重检查
    if (this.processedMessages.has(dingtalkMessage.messageId)) {
      console.log('[DingtalkConnector] ℹ️ 消息已处理过，跳过:', messageId);
      return;
    }
    
    // 基于内容去重
    const contentKey = `${dingtalkMessage.sender.id}:${dingtalkMessage.content.text}`;
    const now = Date.now();
    const lastTime = this.recentMessages.get(contentKey);
    
    if (lastTime && (now - lastTime) < this.MESSAGE_DEDUP_WINDOW) {
      console.log('[DingtalkConnector] ℹ️ 相同内容消息，跳过');
      return;
    }
    
    // 更新去重缓存
    this.processedMessages.add(dingtalkMessage.messageId);
    this.recentMessages.set(contentKey, now);
    
    // 限制缓存大小
    if (this.processedMessages.size > this.MAX_PROCESSED_MESSAGES) {
      const firstItem = this.processedMessages.values().next().value;
      if (firstItem) {
        this.processedMessages.delete(firstItem);
      }
    }
    
    // 清理过期缓存
    for (const [key, timestamp] of this.recentMessages.entries()) {
      if (now - timestamp > this.MESSAGE_DEDUP_WINDOW) {
        this.recentMessages.delete(key);
      }
    }
    
    // 处理不同类型的消息
    if (dingtalkMessage.content.type === 'image') {
      await this.handleImageMessage(dingtalkMessage, content);
    } else if (dingtalkMessage.content.type === 'file') {
      await this.handleFileMessage(dingtalkMessage, content);
    }
    
    // 安全检查
    if (!this.checkSecurity(dingtalkMessage)) {
      console.log('[DingtalkConnector] ℹ️ 安全检查未通过');
      return;
    }
    
    // 转发到 ConnectorManager
    await this.connectorManager.handleIncomingMessage('dingtalk', dingtalkMessage as any);
  }
  
  /**
   * 处理图片消息
   */
  private async handleImageMessage(message: DingtalkIncomingMessage, content: any): Promise<void> {
    const imageKey = content.imageKey || content.mediaId;
    if (imageKey) {
      try {
        const downloadedImage = await this.downloadFile(imageKey, 'image');
        if (downloadedImage) {
          message.content.imageKey = imageKey;
          message.content.imagePath = downloadedImage.path;
          message.content.text = '[收到图片]';
        }
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 下载图片失败:', error);
        message.content.text = '[图片下载失败]';
      }
    }
  }
  
  /**
   * 处理文件消息
   */
  private async handleFileMessage(message: DingtalkIncomingMessage, content: any): Promise<void> {
    const fileKey = content.fileKey || content.mediaId;
    const fileName = content.fileName || '未知文件';
    if (fileKey) {
      try {
        const downloadedFile = await this.downloadFile(fileKey, 'file', fileName);
        if (downloadedFile) {
          message.content.fileKey = fileKey;
          message.content.filePath = downloadedFile.path;
          message.content.fileName = downloadedFile.name;
          message.content.text = '[收到文件]';
        }
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 下载文件失败:', error);
        message.content.text = `[文件下载失败: ${fileName}]`;
      }
    }
  }
  
  /**
   * 下载文件/图片
   */
  private async downloadFile(
    mediaId: string,
    type: 'image' | 'file',
    originalFileName?: string
  ): Promise<{ path: string; name: string } | null> {
    try {
      const token = await this.getAccessToken();
      if (!token) return null;
      
      // 调用钉钉媒体文件下载 API
      const response = await fetch(
        `https://oapi.dingtalk.com/media/download?access_token=${token}&media_id=${mediaId}`
      );
      
      if (!response.ok) {
        throw new Error(`下载失败: ${response.status}`);
      }
      
      const crypto = await import('crypto');
      const id = crypto.randomBytes(8).toString('hex');
      const ext = type === 'image' ? '.png' : path.extname(originalFileName || '');
      const safeFileName = `dingtalk_${type}_${id}${ext}`;
      const filePath = path.join(this.getTempUploadDir(), safeFileName);
      
      const buffer = await response.buffer();
      fs.writeFileSync(filePath, buffer);
      
      return { path: filePath, name: safeFileName };
    } catch (error) {
      console.error('[DingtalkConnector] ❌ 下载文件异常:', error);
      return null;
    }
  }
  
  /**
   * 获取用户名
   */
  private async fetchUserName(userId: string): Promise<string> {
    // 先查缓存
    const cached = this.userNameCache.get(userId);
    if (cached) {
      return cached;
    }
    
    try {
      const token = await this.getAccessToken();
      if (!token) {
        return `用户_${userId.slice(-8)}`;
      }
      
      // 调用钉钉获取用户信息 API
      const response = await fetch(
        `https://oapi.dingtalk.com/user/get?access_token=${token}&userid=${userId}`
      );
      const data = await response.json() as any;
      
      const name = data.name || data.nick || data.errmsg;
      if (name) {
        this.userNameCache.set(userId, name);
        return name;
      }
    } catch (error) {
      console.warn('[DingtalkConnector] ⚠️ 获取用户名失败:', getErrorMessage(error));
    }
    
    const fallback = `用户_${userId.slice(-8)}`;
    return fallback;
  }
  
  /**
   * 映射钉钉消息类型到统一类型
   */
  private mapMessageType(msgType: string): 'text' | 'image' | 'file' | 'markdown' | 'link' | 'actionCard' {
    switch (msgType) {
      case 'image':
        return 'image';
      case 'file':
        return 'file';
      case 'markdown':
        return 'markdown';
      case 'link':
        return 'link';
      case 'actionCard':
        return 'actionCard';
      default:
        return 'text';
    }
  }
  
  /**
   * 从消息内容中提取文本
   */
  private extractText(content: any, msgType: string): string {
    if (typeof content === 'string') {
      return content;
    }
    
    switch (msgType) {
      case 'text':
        return content.text || '';
      case 'markdown':
        return content.title + '\n' + (content.text || '');
      case 'link':
        return content.title + '\n' + (content.text || '') + '\n' + (content.messageUrl || '');
      case 'actionCard':
        return content.title + '\n' + (content.text || '');
      default:
        return JSON.stringify(content);
    }
  }
  
  /**
   * 安全检查
   */
  private checkSecurity(message: DingtalkIncomingMessage): boolean {
    // 单聊：检查配对状态
    if (message.conversation.type === 'p2p') {
      return this.pairing!.verifyPairingCode(message.sender.id);
    }
    
    // 群组消息：检查是否 @ 了机器人 或 是系统指令
    const isMediaMessage = message.content.type === 'image' || message.content.type === 'file';
    const isSystemCommand = /^\/\w+/.test((message.content.text || '').trim());
    
    if (!isMediaMessage && !isSystemCommand && !message.mentions?.isBotMentioned) {
      return false;
    }
    
    return true;
  }
  
  // ========== 消息发送 ==========
  
  outbound = {
    sendMessage: async (params: {
      conversationId: string;
      content: string;
      replyTo?: string;
      replyToMessageId?: string;
    }): Promise<void> => {
      try {
        const token = await this.getAccessToken();
        if (!token) {
          throw new Error('获取 access_token 失败');
        }
        
        // 发送文本消息
        const payload = {
          access_token: token,
          msgtype: 'text',
          chatid: params.conversationId,
          text: {
            content: params.content,
          },
        };
        
        const response = await fetch('https://oapi.dingtalk.com/robot/send', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload),
        });
        
        const result = await response.json() as any;
        if (result.errcode && result.errcode !== 0) {
          throw new Error(`发送消息失败: ${result.errmsg}`);
        }
        
        console.log('[DingtalkConnector] ✅ 消息发送成功');
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 发送消息失败:', error);
        throw error;
      }
    },
    
    sendImage: async (params: {
      conversationId: string;
      imagePath: string;
      caption?: string;
      replyToMessageId?: string;
    }): Promise<void> => {
      try {
        // 1. 先上传图片到钉钉
        const token = await this.getAccessToken();
        if (!token) {
          throw new Error('获取 access_token 失败');
        }
        
        // 读取图片文件
        const imageBuffer = fs.readFileSync(params.imagePath);
        
        // 上传图片
        const formData = new FormData();
        formData.append('access_token', token);
        formData.append('type', 'image');
        formData.append('media', new Blob([imageBuffer]), 'image.png');
        
        const uploadResponse = await fetch('https://oapi.dingtalk.com/media/upload', {
          method: 'POST',
          body: formData,
        });
        
        const uploadResult = await uploadResponse.json() as any;
        if (uploadResult.errcode && uploadResult.errcode !== 0) {
          throw new Error(`上传图片失败: ${uploadResult.errmsg}`);
        }
        
        const mediaId = uploadResult.media_id;
        
        // 2. 发送图片消息
        const sendPayload = {
          access_token: token,
          msgtype: 'image',
          chatid: params.conversationId,
          image: {
            media_id: mediaId,
          },
        };
        
        const sendResponse = await fetch('https://oapi.dingtalk.com/robot/send', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(sendPayload),
        });
        
        const sendResult = await sendResponse.json() as any;
        if (sendResult.errcode && sendResult.errcode !== 0) {
          throw new Error(`发送图片失败: ${sendResult.errmsg}`);
        }
        
        // 3. 如果有说明文字，再发一条文本消息
        if (params.caption) {
          await this.outbound.sendMessage({
            conversationId: params.conversationId,
            content: params.caption,
          });
        }
        
        console.log('[DingtalkConnector] ✅ 图片发送成功');
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 发送图片失败:', error);
        throw error;
      }
    },
    
    sendFile: async (params: {
      conversationId: string;
      filePath: string;
      fileName?: string;
      replyToMessageId?: string;
    }): Promise<void> => {
      try {
        // 1. 先上传文件到钉钉
        const token = await this.getAccessToken();
        if (!token) {
          throw new Error('获取 access_token 失败');
        }
        
        // 读取文件
        const fileBuffer = fs.readFileSync(params.filePath);
        const originalFileName = params.fileName || path.basename(params.filePath);
        
        // 上传文件
        const formData = new FormData();
        formData.append('access_token', token);
        formData.append('type', 'file');
        formData.append('media', new Blob([fileBuffer]), originalFileName);
        
        const uploadResponse = await fetch('https://oapi.dingtalk.com/media/upload', {
          method: 'POST',
          body: formData,
        });
        
        const uploadResult = await uploadResponse.json() as any;
        if (uploadResult.errcode && uploadResult.errcode !== 0) {
          throw new Error(`上传文件失败: ${uploadResult.errmsg}`);
        }
        
        const mediaId = uploadResult.media_id;
        
        // 2. 发送文件消息
        const sendPayload = {
          access_token: token,
          msgtype: 'file',
          chatid: params.conversationId,
          file: {
            media_id: mediaId,
          },
        };
        
        const sendResponse = await fetch('https://oapi.dingtalk.com/robot/send', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(sendPayload),
        });
        
        const sendResult = await sendResponse.json() as any;
        if (sendResult.errcode && sendResult.errcode !== 0) {
          throw new Error(`发送文件失败: ${sendResult.errmsg}`);
        }
        
        console.log('[DingtalkConnector] ✅ 文件发送成功');
      } catch (error) {
        console.error('[DingtalkConnector] ❌ 发送文件失败:', error);
        throw error;
      }
    },
  };
  
  // ========== Pairing 机制 ==========
  
  pairing = {
    generatePairingCode: (userId: string, userName?: string, openId?: string): string => {
      const code = Math.random().toString(36).substring(2, 8).toUpperCase();
      
      const store = SystemConfigStore.getInstance();
      
      // 检查是否是第一个用户
      const existingRecords = store.getAllPairingRecords('dingtalk');
      const isFirstUser = existingRecords.length === 0;
      
      // 存储配对记录
      store.savePairingRecord('dingtalk', userId, code, userName, openId);
      
      // 第一个用户自动批准并设为管理员
      if (isFirstUser) {
        store.approvePairingRecord(code);
        store.setAdminPairing('dingtalk', userId, true);
        this.connectorManager.notifyPairingApproved('dingtalk', userId, openId);
      } else {
        broadcastPendingCount();
      }
      
      return code;
    },
    
    verifyPairingCode: (userId: string): boolean => {
      const store = SystemConfigStore.getInstance();
      const record = store.getPairingRecordByUser('dingtalk', userId);
      
      if (!record) {
        return false;
      }
      
      return record.approved;
    },
    
    approvePairing: async (code: string): Promise<void> => {
      const store = SystemConfigStore.getInstance();
      store.approvePairingRecord(code);
    },
  };
  
  /**
   * 配对批准后发送欢迎消息
   */
  onPairingApproved(userId: string, openId?: string): void {
    this.outbound.sendMessage({
      conversationId: userId,
      content: '✅ 授权完成，你可以开始和 DeepBot 对话了。\n\n发送「你能做什么」获取使用帮助。',
    }).catch(() => {});
  }
  
  /**
   * 获取群组名称
   */
  async getChatName(chatId: string): Promise<string | null> {
    try {
      const token = await this.getAccessToken();
      if (!token) return null;
      
      const response = await fetch(
        `https://oapi.dingtalk.com/chat/get?access_token=${token}&chatid=${chatId}`
      );
      const data = await response.json() as any;
      
      if (data.chatid) {
        return data.name || null;
      }
      
      return null;
    } catch (error) {
      console.warn('[DingtalkConnector] ⚠️ 获取群名称失败:', getErrorMessage(error));
      return null;
    }
  }
}
