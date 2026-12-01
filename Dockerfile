# Imagen única para los 3 consumers: docker-compose elige qué script corre cada contenedor.
FROM node:22-alpine

WORKDIR /app
ENV NODE_ENV=production

# Solo dependencias de producción, exactamente las de package-lock.json
COPY package.json package-lock.json ./
RUN npm ci --omit=dev --no-audit --no-fund && npm cache clean --force

COPY src ./src

# Sin privilegios de root (el usuario "node" ya viene en la imagen oficial)
USER node

CMD ["node", "src/logs.js"]
