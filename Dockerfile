FROM node:22-bookworm-slim
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --ignore-scripts --no-audit --no-fund && mkdir /data && chown node:node /data
COPY src/ ./src/
RUN chmod -R a+rX /app/src && chmod a+r /app/package*.json
ENV NCWE_COLLAB_DATA=/data
USER node
CMD ["node", "src/index.js"]
