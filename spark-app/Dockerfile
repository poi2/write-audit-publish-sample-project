FROM openjdk:11-jre-slim

# Mavenをインストール
RUN apt-get update && \
    apt-get install -y maven && \
    rm -rf /var/lib/apt/lists/*

# 作業ディレクトリを設定
WORKDIR /app

# プロジェクトファイルをコピー
COPY pom.xml .
COPY src/ src/

# アプリケーションをビルド
RUN mvn clean package -DskipTests

# JARファイルを実行可能な場所にコピー
RUN cp target/audit-processor-1.0.0.jar app.jar

# 実行コマンド
CMD ["java", "-jar", "app.jar"]