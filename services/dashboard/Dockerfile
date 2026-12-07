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
# The stock nginx.conf says `worker_processes auto`: one worker per CPU nginx sees, which is every
# CPU of the node, not the pod's limit. On the school node (256 CPUs) that hit the 64Mi memory
# limit before nginx was up (OOMKilled, 3 Dec 2026). Two workers are plenty for static files and
# a small proxy. The grep fails the build if the stock file stops having that line.
USER root
RUN sed -i 's/^worker_processes .*;$/worker_processes 2;/' /etc/nginx/nginx.conf && \
    grep -qx 'worker_processes 2;' /etc/nginx/nginx.conf
USER 101
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
EXPOSE 8080
