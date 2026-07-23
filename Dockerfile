# Multi-stage: compile with dev dependencies, ship only what runtime needs.
FROM node:22-alpine AS build
WORKDIR /app
COPY package*.json ./
RUN npm ci
COPY tsconfig*.json ./
COPY src ./src
RUN npm run build

FROM node:22-alpine AS runtime
WORKDIR /app
ENV NODE_ENV=production
COPY package*.json ./
RUN npm ci --omit=dev && npm cache clean --force
COPY --from=build /app/dist ./dist
COPY web ./web

# Run as the unprivileged user the base image already provides.
USER node
EXPOSE 3000
CMD ["node", "dist/server.js"]
