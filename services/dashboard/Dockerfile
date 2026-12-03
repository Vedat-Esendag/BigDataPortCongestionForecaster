# Build from the dashboard folder:  docker build -t dashboard services/dashboard
ARG NODE_VERSION=24

FROM node:${NODE_VERSION}-alpine AS build
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci
COPY . .
RUN npm run build

# nginx only serves the static build and proxies /api. The unprivileged image runs as the `nginx`
# user (uid 101), not root, so it listens on 8080: ports below 1024 need root.
FROM nginxinc/nginx-unprivileged:stable-alpine
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 8080
