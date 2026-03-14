FROM node:20-alpine

WORKDIR /app

COPY package.json /repo/package.json
COPY shared/package.json /repo/shared/package.json
COPY orchestrator/package.json /repo/orchestrator/package.json

WORKDIR /repo
RUN npm install

COPY shared /repo/shared
COPY orchestrator /repo/orchestrator
COPY workflow.yaml /workflow.yaml

WORKDIR /repo/orchestrator

ENV WORKFLOW_YAML_PATH=/workflow.yaml

EXPOSE 3000

CMD ["npm", "start"]

