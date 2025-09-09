FROM node:18-alpine

# 作業ディレクトリを設定
WORKDIR /app

# package.jsonをコピー
COPY package.json ./

# 全ての依存関係をインストール（開発依存関係も含む）
RUN npm install

# TypeScript設定とソースコードをコピー
COPY tsconfig.json ./
COPY src/ ./src/

# TypeScriptビルド
RUN npm run build

# 不要なファイルをクリーンアップ
RUN npm cache clean --force

# 非rootユーザーを作成
RUN addgroup -g 1001 -S nodejs && adduser -S appuser -u 1001

# アプリケーションファイルの所有者を変更
RUN chown -R appuser:nodejs /app

# 非rootユーザーに切り替え
USER appuser

# ヘルスチェック
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD node -e "console.log('Health check')" || exit 1

# アプリケーションを起動
CMD ["npm", "start"]