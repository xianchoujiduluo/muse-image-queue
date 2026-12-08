FROM node:22-alpine

# 零第三方依赖，只需要 node 与 wget（healthcheck 用）
RUN apk add --no-cache wget

WORKDIR /app

COPY package.json ./
COPY server.js ./
COPY openapi.json ./
COPY examples ./examples

RUN mkdir -p /app/public /app/logs

ENV PORT=8787 \
    HOST=0.0.0.0 \
    DATA_DIR=/app/public \
    LOG_DIR=/app/logs

EXPOSE 8787

# 用非 root 运行
RUN addgroup -S app && adduser -S app -G app \
    && chown -R app:app /app
USER app

CMD ["node", "server.js"]
