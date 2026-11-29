FROM node:20-alpine
WORKDIR /app

ARG SVC
ENV SERVICE_NAME=${SVC}

# Dependencies first (cached layer shared by all services)
COPY package.json ./
RUN npm install --omit=dev

# Shared library + the one service that this image runs
COPY common ./common
COPY services/${SVC} ./services/${SVC}
COPY tools ./tools

CMD ["sh", "-c", "node services/$SERVICE_NAME/index.js"]
