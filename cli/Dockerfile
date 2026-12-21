ARG NODE_IMAGE=node:26-bookworm-slim
FROM ${NODE_IMAGE} AS build
WORKDIR /app/cli
COPY cli/package*.json ./
RUN npm ci --ignore-scripts
COPY cli/tsconfig.json ./
COPY cli/scripts ./scripts
COPY cli/src ./src
RUN npm run build && npm prune --omit=dev --ignore-scripts

FROM ${NODE_IMAGE}
WORKDIR /app/cli
ENV NODE_ENV=production
ARG LAB_BUILD_REVISION=unrecorded
ENV LAB_BUILD_REVISION=$LAB_BUILD_REVISION
COPY --from=build /app/cli/package.json ./
COPY --from=build /app/cli/node_modules ./node_modules
COPY --from=build /app/cli/dist ./dist
COPY proto /app/proto
COPY deploy /app/deploy
RUN mkdir /artifacts && chown node:node /artifacts
USER node
RUN node dist/index.js lab describe smoke > /dev/null
EXPOSE 8080
ENTRYPOINT ["node", "/app/cli/dist/index.js"]
CMD ["--help"]
