FROM node:20-alpine

WORKDIR /app

COPY package*.json ./

RUN npm install --frozen-lockfile || npm install

COPY src/ ./src/

EXPOSE 3000

CMD ["node", "src/app.js"]
