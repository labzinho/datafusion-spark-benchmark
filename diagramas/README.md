# Diagramas

Cada imagem do tutorial existe em dois formatos, com o mesmo nome:

- **`.svg`**: a imagem que aparece no README.
- **`.excalidraw`**: a cena editável. Abra em [excalidraw.com](https://excalidraw.com) (menu **Abrir**, ou arraste o arquivo para a página) para editar ou desenhar por cima durante a aula.

Paleta: verde-azulado (`#0c8599` / `#c5f6fa`) para o DataFusion, laranja (`#e8590c` / `#ffe8cc`) para o Spark, roxo (`#6741d9` / `#e5dbff`) para o Comet, amarelo (`#fff9db`) para notas, verde e vermelho para resultado bom e ruim.

| Arquivo | Seção | Conteúdo |
|---|---|---|
| `01a-dois-caminhos` | 1.1 | a mesma SQL nos dois motores: Catalyst, codegen e JVM × regras, execução vetorizada e Arrow; o AQE replanejando |
| `01b-comet` | 1.2 | o plano físico do Spark com e sem o Comet, e o *fallback* da UDF Python |
| `01c-escala-falhas` | 1.5 | driver e executores com reexecução pela linhagem × um processo com várias partições |
| `02a-topologia` | Ambiente | as 3 EC2, o bucket S3, portas e quem fala com quem |
| `02b-harness` | 2 | hub → agente → processo do motor; onde cada tempo e cada métrica é medido |

## Gerador

As cenas são geradas por código, em [`gerador/`](gerador/): uma cena por arquivo em `gerador/scenes/`, montada com a API de skeleton do Excalidraw e exportada pelo próprio Excalidraw num Chromium headless (Playwright). O Excalidraw vem do npm e é empacotado localmente com o esbuild, sem CDN.

```bash
cd diagramas/gerador && npm install
node export-all.mjs "$PWD/.."                      # todos
node export-all.mjs "$PWD/.." 01b-comet            # só um
```

Se o Playwright não achar o navegador, aponte para um Chromium instalado: `CHROMIUM=/caminho/do/chromium node export-all.mjs "$PWD/.."`.
