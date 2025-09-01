FROM node:18-alpine

# 作業ディレクトリを設定
WORKDIR /app

# package.jsonとpackage-lock.jsonをコピー
COPY package*.json ./

# 依存関係をインストール
RUN npm ci --only=production

# TypeScript設定とソースコードをコピー
COPY tsconfig.json ./
COPY src/ ./src/

# TypeScriptをインストールしてビルド
RUN npm install -g typescript && npm run build

# 本番用の依存関係のみを残す
RUN npm ci --only=production && npm cache clean --force

# 非rootユーザーを作成
RUN addgroup -g 1001 -S nodejs && adduser -S appuser -u 1001

# アプリケーションファイルの所有者を変更
CHOWN appuser:nodejs /app

# 非rootユーザーに切り替え
USER appuser

# ヘルスチェック
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD node -e "console.log('Health check')" || exit 1

# アプリケーションを起動
CMD ["npm", "start"]