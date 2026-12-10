FROM nginx:1.27-alpine

ENV MBOX_MANAGER_NGINX_PORT=8090 \
    MBOX_MANAGER_UPSTREAM=http://127.0.0.1:8080 \
    MBOX_MANAGER_IDAM_UPSTREAM=http://127.0.0.1:32101 \
    MBOX_MANAGER_WORKSPACE=/var/lib/mboxmgr

RUN mkdir -p /var/lib/mboxmgr/nginx/logs /var/lib/mboxmgr/nginx/temp

COPY nginx/nginx.conf.template /etc/nginx/templates/nginx.conf.template
COPY scripts/start-nginx-container.sh /usr/local/bin/start-nginx-container
RUN sed -i 's/\r$//' /usr/local/bin/start-nginx-container \
    && chmod +x /usr/local/bin/start-nginx-container

# 仅用于开发和测试：复制共享 Mock Agent UI。
# 真实环境必须替换为真实 Agent UI 的构建产物，例如：
# COPY ui/dist/ /usr/share/nginx/html/
COPY mock/web/index.html /usr/share/nginx/html/index.html

EXPOSE 8090

ENTRYPOINT ["/usr/local/bin/start-nginx-container"]
CMD ["run"]
