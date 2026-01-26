FROM python:3.12-alpine

COPY immich_auto_stack.py requirements.txt /script/
COPY immich_client /script/immich_client/

RUN pip install --no-cache-dir -r /script/requirements.txt \
    && chmod +x /script/*.py \
    && rm -rf /tmp/* /var/tmp/* /var/cache/apk/* /var/cache/distfiles/*

CMD ["python", "/script/immich_auto_stack.py"]
