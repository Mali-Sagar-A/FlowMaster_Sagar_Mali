FROM node:20-alpine

WORKDIR /repo

COPY package.json /repo/package.json
COPY shared/package.json /repo/shared/package.json
COPY credit-service/package.json /repo/credit-service/package.json

RUN npm install

COPY shared /repo/shared
COPY credit-service /repo/credit-service

WORKDIR /repo/credit-service

EXPOSE 3002

CMD ["npm", "start"]

