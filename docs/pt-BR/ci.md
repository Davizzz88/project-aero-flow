<p align="center"><a href="../../README.pt-BR.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <a href="../en/ci.md">English</a> &nbsp;·&nbsp; <strong>Português (Brasil)</strong></p>

# Integração contínua

O [workflow de CI](../../.github/workflows/ci.yml) roda em Pull Requests para
`main`, em pushes na `main` e em execuções manuais. O badge do README acompanha
os pushes na `main`. Para conferir uma alteração proposta, abra a aba **Checks**
do respectivo Pull Request.

## Quatro verificações obrigatórias

| Check | O que verifica |
| --- | --- |
| `Quality` | Lint e formatação com Ruff, seguidos do mypy em modo estrito no código-fonte e nos scripts. A cobertura de tipos das bibliotecas externas é limitada. |
| `Tests (ubuntu-latest)` | Testes do pipeline com dados sintéticos, da CLI, da API e do sistema de arquivos no Linux. |
| `Tests (windows-latest)` | A mesma suíte no Windows, incluindo o mecanismo de bloqueio de arquivos desse sistema. |
| `Build` | Geração do pacote fonte e do wheel, conferência das dependências de execução e testes da CLI instalada e do esquema OpenAPI fora da cópia do repositório. |

Os jobs rodam de forma independente com Python 3.14 e uv 0.13.13. Os testes
usam dados temporários e dispensam os arquivos do BTS. O job de testes de
cada sistema salva o cache de dependências. Quality e Build reutilizam o
cache do Linux quando disponível.

## Reproduzir as verificações localmente

Na raiz do projeto, use as versões de Python e uv indicadas acima. Execute
os mesmos comandos em cada sistema operacional para testar o comportamento
do respectivo sistema de arquivos.

```shell
uv sync --locked
uv run --locked ruff check src tests scripts
uv run --locked ruff format --check src tests scripts
uv run --locked mypy --strict --follow-imports=silent --ignore-missing-imports src scripts
uv run --locked python scripts/run_pytest.py -q -rs
```

O [executor de testes](../../scripts/run_pytest.py) substitui `.pytest-output/pytest.log`
e cria um diretório em `.pytest-runs/` por execução. Ele rejeita a opção
`--basetemp` e informa falhas de limpeza. Uma interrupção abrupta pode deixar
arquivos temporários. Confira os motivos de testes ignorados na saída de `-rs`.

### Verificar o pacote instalado

Execute este bloco no Bash, em um clone novo no Linux. O primeiro comando
do uv ajusta o ambiente virtual do clone para manter apenas as dependências
de execução. As verificações finais rodam fora da árvore de código para
testar o wheel instalado.

```bash
(
  set -e
  uv sync --locked --no-dev --no-install-project
  uv build
  uv pip install --no-deps dist/*.whl
  uv pip check
  source .venv/bin/activate
  cd "$HOME"
  aeroflow --version
  aeroflow --help
  python -I -c "from aeroflow.api import create_app; create_app().openapi()"
)
```

## Resolver uma falha

1. Abra as [execuções da CI](https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml), selecione a do seu
   commit e expanda a etapa que falhou. Em caso de falha nos testes, abra
   **Show test results** ou baixe o artefato `pytest-ubuntu-latest` ou
   `pytest-windows-latest` no resumo da execução. Os logs de testes com falha
   ficam disponíveis por sete dias.
2. Se `uv sync --locked` falhar porque o arquivo de dependências está
   desatualizado, confira as alterações de dependências, rode `uv lock` e revise
   as diferenças antes do commit. Em caso de erro de formatação, execute
   `uv run --locked ruff format src tests scripts` e confira as mudanças.
3. Envie a correção à branch do PR. Uma nova revisão cancela a execução
   anterior daquele PR se ainda estiver em andamento. Para uma verificação
   manual, acesse **Actions → CI → Run workflow** e selecione a branch.

## Integrar à main

Abra um Pull Request e mantenha a branch atualizada em relação à `main`.
Resolva as conversas de revisão e aguarde os quatro checks obrigatórios na
revisão atual. Não é preciso obter aprovação de outro revisor. As regras
também valem para administradores. A proteção bloqueia pushes diretos, pushes
forçados e a exclusão da `main`. Após o merge, confira a nova execução na
`main`. A CI gera o pacote sem publicá-lo.
