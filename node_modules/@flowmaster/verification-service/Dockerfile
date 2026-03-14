FROM node:20-alpine

WORKDIR /repo

COPY package.json /repo/package.json
COPY shared/package.json /repo/shared/package.json
COPY verification-service/package.json /repo/verification-service/package.json

RUN npm install

COPY shared /repo/shared
COPY verification-service /repo/verification-service

WORKDIR /repo/verification-service

EXPOSE 3001

CMD ["npm", "start"]

