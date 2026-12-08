# Патчи оглавлений (`toc.yaml`) и индексных страниц для PR в `yandex-cloud/docs`

При подготовке PR в форке `yandex-cloud/docs` (строго только в `ru/`, без правок `en/`, `presets.yaml`, `redirects.yaml`, `api-ref/`, `cli-ref/`, `tf-ref.md`) добавьте привязку нового руководства в два файла оглавлений и обзорную индексную страницу. Номера строк и отступы проверены против коммита `2a674ee8`.

## 1. `ru/managed-spqr/toc.yaml`

Добавьте раздел **Практические руководства** после **Пошаговые инструкции** (после строки `39`, перед `  - name: Концепции` на строке `40`; отступ **2 пробела**):

```yaml
  - name: Практические руководства
    items:
      - name: Отказоустойчивая ячеистая архитектура на {{ mspqr-name }}
        href: tutorials/spqr-fault-tolerant-cell-architecture.md
```

## 2. `ru/tutorials/toc.yaml`

В секции **Построение Data Platform** добавьте отдельный подраздел **`{{ mspqr-name }}`** после ветки `{{ PG }}` (сразу после строки `1315` `href: dataplatform/mpg-vector-extension.md` и перед строкой `1316` `      - name: '{{ VLK }}'`; отступ **6 пробелов**):

```diff
           - name: >-
               Выполнение аналитических запросов в {{ mpg-name }} с обработкой в
               {{ mch-name }}
             href: dataplatform/mpg-pg-clickhouse-extension.md
           - name: >-
               Векторный поиск в {{ mpg-name }} с использованием расширения pgvector
             href: dataplatform/mpg-vector-extension.md
+      - name: '{{ mspqr-name }}'
+        items:
+          - name: Отказоустойчивая ячеистая архитектура на {{ mspqr-name }}
+            href: dataplatform/spqr-fault-tolerant-cell-architecture.md
       - name: '{{ VLK }}'
```

*(Если редактор предпочтет разместить пункт внутри существующей ветки `{{ PG }}`, вставьте его после `href: dataplatform/mpg-vector-extension.md` на отступе **10 пробелов** — этот нижний контекст однозначно отличает ветку `{{ PG }}` от веток `{{ CH }}` и `{{ data-transfer-full-name }}`.)*

## 3. `ru/tutorials/dataplatform/index.md`

В секцию `## Хранение, архивация, жизненный цикл данных {#storage-archiving}` (после `* [{#T}](storedoc-sharding.md)`) добавьте пункт:

```markdown
* [{#T}](spqr-fault-tolerant-cell-architecture.md)
```

## Связанный Issue

* Issue в `yandex-cloud/docs`: https://github.com/yandex-cloud/docs/issues/1277
