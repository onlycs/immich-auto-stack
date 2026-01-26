FROM python:3.13-alpine

COPY immich_client immich_auto_stack.py requirements.txt /script/

RUN pip install --no-cache-dir -r /script/requirements.txt \
    && chmod +x /script/*.py \
    && rm -rf /tmp/* /var/tmp/* /var/cache/apk/* /var/cache/distfiles/*

WORKDIR /script
CMD ["python", "/script/immich_auto_stack.py"]
