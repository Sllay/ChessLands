# Servidor de salas de xadrez (WebSocket) para Render.com - plano gratis
# Anti-cheat: o servidor guarda o estado da partida (python-chess) e so
# aceita lance legal, no turno certo, do jogador certo. Cliente nunca
# manda posicao, so o lance; o servidor confirma e repassa com o FEN.
# Protocolo JSON:
# {"tipo":"criar","nome":"Lucas","genero":"F"}
#   -> {"tipo":"sala","codigo":"...","cor":"brancas"|"pretas","pronta":false,...}
#      (a cor do criador e SORTEADA pelo servidor; quem entra pega a outra)
# {"tipo":"entrar","codigo":"...","nome":"Ana","genero":"M"}
#   -> {"tipo":"sala",...,"cor":...,"pronta":true,"oponente":{nome,genero},
#       "nome_brancas":..,"nome_pretas":..,"genero_brancas":..,"genero_pretas":..}
#      e o criador recebe {"tipo":"oponente_entrou", ...mesmo info...}
# Genero/comandante: o comandante e sempre o REI do python-chess
# (e1/e8, anda 1, xeque/mate/roque padrao) e a dama anda como dama
# (d1/d8) — o genero de cada lado so troca o sprite no cliente
# (feminino: Imperatriz com sprite de dama comanda, Imperador com
# sprite de rei anda como dama). Por isso a validacao de lances e
# xadrez padrao e o SAN/PGN continua valido (K/Q pela funcao).
# Cliente antigo (sem nome/genero no criar/entrar): comportamento
# antigo preservado — criador brancas, quem entra pretas.
# {"tipo":"lance","de":[c,l],"para":[c,l],"promocao":"dama"}
#   -> {"tipo":"lance_confirmado","de":..,"para":..,"fen":"..","resultado":""}
#   ou {"tipo":"erro","mensagem":"Lance ilegal"}
# Coordenadas do cliente: col 0-7 (a-h), lin 0-7 (0 = fileira 8, pretas).
#
# Economia (carteira/skins, ver ECONOMIA.md): recompensa por partida
# concluida creditada SO pelo servidor no Firestore (carteiras/{uid} +
# transacoes/{tx} create-only, idempotente por partida) e compra de
# skin na loja (catalogo dinamico em GET /loja-catalogo.json;
# {"tipo":"comprar_skin","token":..,"skin_id":..} ->
# {"tipo":"compra",...}): o servidor valida token/saldo pelo catalogo
# DELE (preco do cliente nunca e aceito), debita gratis primeiro
# (1 paga = 10 gratis) e concede a skin no inventario na MESMA
# transacao Firestore, idempotente por uid+skin (repetir = ja_possui,
# sem cobrar de novo). Sem service account responde
# backend_nao_configurado e NAO cobra nem concede nada. O cliente se
# autentica com o ID token do Firebase ({"tipo":"autenticar","token":..}
# ou campo "token" no criar/entrar/recompensa_bot); o token e validado
# contra as chaves publicas do Google, sem segredo. Escrever no
# Firestore exige a service account do Render (nunca no repo/chat):
# variavel FIREBASE_SERVICE_ACCOUNT_JSON se existir, senao o Secret
# File /etc/secrets/firebase-service-account.json; sem ela o
# servidor valida e calcula, mas responde creditado=false
# (motivo backend_nao_configurado) e o cliente usa o saldo local
# nao-verificado. Online o servidor valida os lances (recompensa
# confiavel); bot e relato do cliente, limitado por teto diario,
# cooldown e partida minima — o teto e o limite do estrago.
#
# Ranqueada (ver ECONOMIA.md, secao Ranqueada): SO conta Google
# (claim firebase.sign_in_provider == "google.com" do ID token;
# convidado/anonimo recebe ranqueada_erro com mensagem clara).
# {"tipo":"ranqueada_entrar","token":..,"nome":..,"genero":..}
#   -> {"tipo":"ranqueada_fila","posicao":1,"esperando":true}
#      ou pareado na hora / {"tipo":"ranqueada_erro","motivo":..,
#      "mensagem":..} (sem_login|convidado|ja_na_fila|ja_em_partida)
# {"tipo":"ranqueada_sair"} -> {"tipo":"ranqueada_saiu","ok":bool}
# Pareamento FIFO simples (sem faixa de patente na v1): os dois
# recebem {"tipo":"ranqueada_pareado","codigo":..,"cor":..,
# "pronta":true,"fen":..,"partida_id":..,"oponente":{nome,genero},
# "nome_brancas":..,...} — cor sorteada; dai em diante e o MESMO
# fluxo de lance da sala comum. No fim (mate/empate/abandono) cada
# um recebe {"tipo":"resultado_ranqueada", detalhamento completo:
# base, bonus_capturas (+lista), ajuste, total, patente_antes/
# depois, pontos_totais, creditado/motivo}. Pontos/patente so o
# servidor escreve (ranqueada/{uid} + transacoes/{tx} idempotente);
# cliente nunca escreve ponto/patente. Abandono (desconectar com a
# partida comecada) = derrota de quem saiu, vitoria de quem ficou,
# pontos calculados das capturas ate ali (partida curta rende
# pouco por construcao: base tem piso, bonus zero sem captura).
#
# Migracao de conta local (convidado criado offline/sem servico de
# contas, so neste aparelho): {"tipo":"migrar_local","token":..,
# "gratis":N,"xp":N} -> {"tipo":"migracao",...}. O cliente primeiro
# registra de verdade no Firebase (anonimo, mesmo nome/genero, via
# ponte JS) e so entao pede a migracao com o ID token. Saldo local
# e relato do cliente (editavel!), por isso: teto duro (gratis/xp),
# paga NUNCA migra (local nunca ganhou paga de verdade), uma vez
# so por uid (transacao deterministica) e so pra carteira nova/
# zerada — carteira com saldo nao e sobrescrita nem somada.
#
# Classico (fila casual): {"tipo":"classico_entrar","token"?,"nome":..,
# "genero":..} — convidado sem token entra com nome; token presente e
# validado (invalido = classico_erro, nao vira convidado). Respostas
# classico_fila/classico_pareado/classico_erro; {"tipo":"classico_sair"}
# -> classico_saiu. Pareia reais FIFO primeiro; sala casual (nao
# ranqueada), recompensa online existente so pra conta Google.
# Bot disfarcado (classico e ranqueada): fila sem par apos a espera
# (ESPERA_BOT_CLASSICO_SEG/ESPERA_BOT_RANQUEADA_SEG) pareia contra um
# bot do servidor que joga como jogador comum no protocolo (nick/
# nivel/patente/skins no perfil do oponente, nenhuma flag visivel;
# a flag fica so na sala, interna). Ranqueada contra bot tem
# anti-farm (teto diario de partidas creditadas; teto de
# pontos por partida = 30% do requisito da patente atual) e
# piedade apos sequencia de derrotas/afogamentos — detalhes na
# secao "Filas, bot disfarcado, piedade e revanche".
# Revanche: em sala casual encerrada, {"tipo":"revanche_pedir"} ->
# o outro recebe revanche_pedido; {"tipo":"revanche_responder",
# "aceitar":bool} -> revanche_aceita (nova sala, cores trocadas) ou
# revanche_recusada (recusa/expiracao 60s). Ranqueada recusa sempre.
# Reconexao/retomada: todo assento recebe "token_retomada" (segredo
# so daquele assento; servidor guarda so o hash) nas mensagens de
# entrada (sala/oponente_entrou/*_pareado/amigo_partida/
# revanche_aceita). Queda de conexao NAO encerra a partida: o
# assento fica reservado por JANELA_RETOMADA_SEG, o oponente recebe
# oponente_desconectou e quem caiu volta com
# {"tipo":"retomar","codigo":..,"token_retomada":..,"token":..?}
# -> {"tipo":"partida_retomada", snapshot completo: fen, lances
# [{de,para,promocao}], turno, cor, perfis/skins dos dois lados,
# relogios (null: o jogo nao tem relogio), token_retomada NOVO
# (rotaciona a cada retomada)} e o oponente recebe
# oponente_reconectou. Token errado/assento ocupado/expirado/
# partida encerrada -> {"tipo":"retomada_erro","motivo":..,
# "mensagem":..} sem revelar o assento. Terceiro nunca ocupa
# assento de partida iniciada (entrar so pega assento nunca
# ocupado). So apos a janela expirar valem as regras antigas de
# abandono (ranqueada/casual/recompensa/piedade). Sair de proposito
# e {"tipo":"sair_partida"}: abandono imediato, sem janela.
# GET /saude -> {"ok":true} (warmup do cliente, sem dados).
#
# Sistemas (eventos/missoes/gacha/amigos/correio/banimento) e painel
# dev: protocolo completo no comentario da secao "Sistemas" mais
# abaixo. Resumo: presenca via autenticar com nome/genero, acoes via
# {"tipo":"sistema",...}, push pra conexao de presenca, painel em
# GET /dev com API dev por WebSocket (chave CHESSLANDS_DEV_CHAVE).
# Pintura server-authoritative: sistema pintura_salvar grava
# pinturas/{uid}; estado_conta/preload e perfil publico (oponente/
# amigos) devolvem pintura{presets[3 hex],camadas}. Multiplayer:
# sala iniciada entra em escolha de cor (cor_estado/cor_escolher/
# cor_pedir/cor_pedido/cor_pedido_responder/cor_confirmar/
# cor_presets) e lance so libera apos cor_final (ver secao Cores).
import asyncio, base64, contextlib, copy, gzip, hashlib, hmac, http.client, json, mimetypes, os, random, re, secrets, signal
import threading, time, urllib.error, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit
import chess
import websockets
_rng = random.SystemRandom()  # sorteios de bot/perfil (nao e segredo)
from websockets.datastructures import Headers
from websockets.http11 import Response

# Export web do Godot servido no mesmo servico: GET / -> web/index.html,
# GET /index.wasm etc. -> arquivos da pasta web/ ao lado deste arquivo.
# Upgrade WebSocket continua caindo no handler de salas (tratar).
PASTA_WEB = Path(__file__).resolve().parent / "web"
TIPOS_EXTRA = {".wasm": "application/wasm", ".pck": "application/octet-stream",
               ".js": "text/javascript", ".html": "text/html; charset=utf-8",
               ".webmanifest": "application/manifest+json",
               ".json": "application/json"}

def _resposta_http(status, corpo, tipo="text/plain; charset=utf-8",
                   gzip_enc=False, cabecalhos=None):
    if isinstance(corpo, str):
        corpo = corpo.encode()
    hs = [("Content-Type", tipo),
          ("Content-Length", str(len(corpo)))]
    extras = list(cabecalhos or [])
    if not any(k.lower() == "cache-control" for k, _v in extras):
        hs.append(("Cache-Control", "no-cache"))
    hs.extend(extras)
    if gzip_enc:
        hs.append(("Content-Encoding", "gzip"))
    return Response(status, "OK" if status == 200 else "Erro", Headers(hs), corpo)

# Cabecalhos de protecao do painel dev e de TODO 404 (o 404 do
# painel tem que ser identico ao de rota inexistente: mesmo status,
# corpo e cabecalhos — nada revela que /dev existe).
CABECALHOS_PROTEGIDOS = [("X-Robots-Tag", "noindex, nofollow"),
                         ("X-Content-Type-Options", "nosniff"),
                         ("Cache-Control", "no-store"),
                         ("Referrer-Policy", "no-referrer")]

def _resposta_404():
    return _resposta_http(404, "ChessLands - não encontrado",
                          cabecalhos=CABECALHOS_PROTEGIDOS)

def _caminho_dev_secreto():
    """CHESSLANDS_DEV_CAMINHO: None = nao definido (painel em /dev,
    fluxo do dono: pegar a chave no Render e entrar em /dev);
    "" = definido mas invalido (fail-closed: /dev vira 404 e nenhum
    caminho serve o painel); "/segredo" = caminho secreto valido
    (/dev vira 404 sempre, so o secreto serve). Formato: 8-128
    caracteres [A-Za-z0-9._~/-], comecando com / (a barra inicial e
    opcional na env)."""
    bruto = (os.environ.get("CHESSLANDS_DEV_CAMINHO", "") or "").strip()
    if not bruto:
        return None
    caminho = bruto if bruto.startswith("/") else "/" + bruto
    caminho = caminho.rstrip("/")
    if not re.fullmatch(r"/[A-Za-z0-9._~-]{8,128}(/[A-Za-z0-9._~-]+)*",
                        caminho) or caminho in ("/dev", "/saude"):
        return ""
    return caminho

# Proxy transparente do helper de login do Firebase: o cliente usa
# authDomain=chesslands.onrender.com (mesma origem do jogo) e
# GET /__/auth/* (+ /__/firebase/init.json) e buscado no
# firebaseapp.com e servido como se fosse daqui. Sem isso o
# signInWithRedirect/linkWithRedirect do mobile volta do Google
# mas o resultado se perde (storage de terceiros particionado no
# Chrome Android: getRedirectResult=null, loop pra tela de login).
# E a "Option 3" oficial do Firebase pra host fora do Hosting.
# Requer tambem https://chesslands.onrender.com/__/auth/handler
# nos Authorized redirect URIs do cliente OAuth web no Google
# Cloud (console, uma vez; manter o do firebaseapp.com junto).
AUTH_HELPER = "https://chess-lands-66a8b.firebaseapp.com"

def _proxy_auth_helper(requisicao):
    destino = AUTH_HELPER + requisicao.path
    pedido = urllib.request.Request(destino, headers={
        "User-Agent": requisicao.headers.get("User-Agent", "ChessLands"),
        "Accept": requisicao.headers.get("Accept", "*/*"),
    })
    try:
        with urllib.request.urlopen(pedido, timeout=10) as resp:
            corpo = resp.read()
            tipo = resp.headers.get("Content-Type",
                                    "text/html; charset=utf-8")
            return _resposta_http(resp.status, corpo, tipo)
    except urllib.error.HTTPError as e:
        return _resposta_http(e.code, e.read() or b"",
                              e.headers.get("Content-Type",
                                            "text/plain; charset=utf-8"))
    except Exception:
        return _resposta_http(502, "ChessLands - login indisponivel")

def _resposta_estatica(requisicao, arquivo, tipo):
    """Arquivo do shell com ETag forte + revalidacao barata (304)
    e gzip de texto: visita repetida nao rebaixa o shell inteiro
    (antes: no-cache sem ETag = download completo toda vez).
    .gz irmao (wasm/js) continua servido como esta."""
    gz = arquivo.with_name(arquivo.name + ".gz")
    if not arquivo.is_file() and gz.is_file():
        corpo = gz.read_bytes()
        etag = '"' + hashlib.sha256(corpo).hexdigest()[:32] + '"'
        if requisicao.headers.get("If-None-Match", "") == etag:
            return Response(304, "Not Modified", Headers([
                ("ETag", etag), ("Cache-Control", "no-cache")]), b"")
        return _resposta_http(200, corpo, tipo, gzip_enc=True,
                              cabecalhos=[("ETag", etag)])
    if not arquivo.is_file():
        return _resposta_404()
    corpo = arquivo.read_bytes()
    comprimido = False
    if arquivo.suffix.lower() in (".html", ".js", ".json",
                                  ".webmanifest", ".css") \
            and "gzip" in requisicao.headers.get(
                "Accept-Encoding", "").lower():
        corpo = gzip.compress(corpo, compresslevel=6)
        comprimido = True
    etag = '"' + hashlib.sha256(corpo).hexdigest()[:32] + '"'
    if requisicao.headers.get("If-None-Match", "") == etag:
        return Response(304, "Not Modified", Headers([
            ("ETag", etag), ("Cache-Control", "no-cache")]), b"")
    return _resposta_http(200, corpo, tipo, gzip_enc=comprimido,
                          cabecalhos=[("ETag", etag),
                                      ("Vary", "Accept-Encoding")])

def processar_http(conexao, requisicao):
    # None = deixa o upgrade WebSocket seguir; Response = responde HTTP puro.
    if "upgrade" in requisicao.headers.get("Connection", "").lower():
        return None
    caminho = unquote(urlsplit(requisicao.path).path)
    if caminho.startswith("/__/auth/") \
            or caminho == "/__/firebase/init.json":
        return _proxy_auth_helper(requisicao)
    if caminho in ("/loja-catalogo", "/loja-catalogo.json"):
        # Catalogo dinamico da loja (publico, sem login): o jogo
        # sincroniza preco/ativo/ordem daqui ao abrir a loja.
        return _resposta_http(200, json.dumps(catalogo_loja()),
                              "application/json")
    if caminho in ("/saude", "/saude/"):
        # Warmup leve do cliente (acordar o servico): sem dados.
        return _resposta_http(200, json.dumps({"ok": True}),
                              "application/json",
                              cabecalhos=[("Cache-Control", "no-store")])
    # Painel dev (ver secao Painel dev): pagina GET inline; a API
    # vai por WebSocket {"tipo":"dev",...} com a chave no corpo da
    # mensagem (process_request do websockets nao entrega body de
    # POST e chave nunca vai em URL). Padrao: /dev serve a tela de
    # chave (o dono pega a chave no Render e entra em /dev — 404
    # total aqui trancaria o proprio dono). Com
    # CHESSLANDS_DEV_CAMINHO definido, /dev vira 404 generico e so
    # o caminho secreto serve. Sem CHESSLANDS_DEV_CHAVE: 404
    # generico em qualquer caminho (nada revela o painel).
    # Variacoes (/dev/*, /admin, ...) caem no 404 generico abaixo.
    secreto = _caminho_dev_secreto()
    if secreto is None:
        caminhos_painel = ("/dev", "/dev/")
    elif secreto:
        caminhos_painel = (secreto, secreto + "/")
    else:
        caminhos_painel = ()
    if caminho in caminhos_painel:
        if not _chave_dev():
            return _resposta_404()
        return _resposta_http(200, PAGINA_DEV_HTML,
                              "text/html; charset=utf-8",
                              cabecalhos=CABECALHOS_PROTEGIDOS + [
                                  ("X-Frame-Options", "DENY")])
    if caminho in ("/dev", "/dev/") or caminho.startswith("/dev/"):
        return _resposta_404()
    if caminho == "/economia-status":
        # Vale pras duas fontes da credencial (variavel ou Secret
        # File) e so diz true com JSON valido — sem expor segredo.
        return _resposta_http(200, json.dumps(
            {"backend_configurado": _service_account() is not None}),
            "application/json")
    if caminho in ("", "/"):
        caminho = "/index.html"
    arquivo = (PASTA_WEB / caminho.lstrip("/")).resolve()
    if PASTA_WEB.resolve() not in arquivo.parents:
        return _resposta_404()
    tipo = TIPOS_EXTRA.get(arquivo.suffix.lower()) \
        or mimetypes.guess_type(arquivo.name)[0] or "application/octet-stream"
    return _resposta_estatica(requisicao, arquivo, tipo)

MAX_MSG = 16384        # bytes por mensagem (token ~1 KB; correio dev)
MAX_SALAS = 200
RATE_JANELA = 10.0     # segundos
RATE_MAX = 30          # mensagens por janela, por conexao
PROMOCOES = {"dama": chess.QUEEN, "torre": chess.ROOK,
             "bispo": chess.BISHOP, "cavalo": chess.KNIGHT}

salas = {}  # codigo -> {"jogadores": [ws_brancas|None, ws_pretas|None],
fila_ranqueada = []  # entradas {ws, estado, uid, nome, genero, desde, ...}
fila_classico = []   # idem, fila casual (convidado permitido)
conexoes = {}  # ws -> estado {codigo, cor, uid, provedor} (o pareamento
               # da ranqueada escreve no estado do OUTRO jogador, que
               # esta esperando na fila sem mandar mensagem)
            #            "perfis": [{nome,genero}|None, {nome,genero}|None],
            #            "tabuleiro": chess.Board, "iniciou": bool, "encerrada": bool}
            # jogadores[0] e sempre BRANCAS e [1] PRETAS (quem criou pode
            # cair em qualquer um dos dois: a cor e sorteada na criacao).

NOME_RE = re.compile(r"^[A-Za-z0-9_-]{3,8}$")

def perfil_de(dados):
    # Nome/genero vindos do cliente, validados/saneados: nome fora do
    # formato vira generico, genero so "F"/"M". (A unicidade do nome e
    # do registro de contas; aqui e so exibicao na partida.)
    nome = str(dados.get("nome", "")).strip()
    if not NOME_RE.match(nome):
        nome = "Jogador"
    genero = "F" if str(dados.get("genero", "M")).upper() == "F" else "M"
    return {"nome": nome, "genero": genero}

def info_sala(sala, meu_indice):
    # Nomes/generos dos dois lados ("" / "M" enquanto o outro nao entrou).
    perfis = sala["perfis"]
    outro = perfis[1 - meu_indice]
    return {
        "oponente": outro,
        "nome_brancas": perfis[0]["nome"] if perfis[0] else "",
        "nome_pretas": perfis[1]["nome"] if perfis[1] else "",
        "genero_brancas": perfis[0]["genero"] if perfis[0] else "M",
        "genero_pretas": perfis[1]["genero"] if perfis[1] else "M",
    }

JANELA_RETOMADA_SEG = 180  # assento reservado apos queda (3 min)

def _garantir_retomada(sala):
    sala.setdefault("retomada_hashes", [None, None])
    sala.setdefault("desconectado_em", [None, None])
    sala.setdefault("tarefas_retomada", [None, None])
    return sala

def _emitir_token_retomada(sala, indice):
    """Token novo pro assento (rotaciona: o anterior morre na
    hora). Servidor guarda so o SHA-256; o token cru vai so pro
    dono do assento, na mensagem de entrada/retomada dele."""
    _garantir_retomada(sala)
    token = secrets.token_urlsafe(32)
    sala["retomada_hashes"][indice] = hashlib.sha256(
        token.encode()).hexdigest()
    return token

def _lances_snapshot(sala):
    lances = []
    for lance in sala["tabuleiro"].move_stack:
        promocao = {chess.QUEEN: "dama", chess.ROOK: "torre",
                    chess.BISHOP: "bispo",
                    chess.KNIGHT: "cavalo"}.get(lance.promotion, "")
        lances.append({
            "de": [chess.square_file(lance.from_square),
                   7 - chess.square_rank(lance.from_square)],
            "para": [chess.square_file(lance.to_square),
                     7 - chess.square_rank(lance.to_square)],
            "promocao": promocao, "uci": lance.uci()})
    return lances

def _snapshot_retomada(codigo, sala, indice):
    """Estado completo pra reconstruir a partida no cliente a
    partir do servidor (autoridade): FEN, lances, turno, cores,
    perfis/skins, modo e o token rotacionado do assento."""
    tabuleiro = sala["tabuleiro"]
    modo = ("ranqueada" if sala.get("ranqueada")
            else "classico" if sala.get("classico") else "casual")
    cor_payload = _cor_payload_para(sala, indice) \
        if sala.get("iniciou") else None
    return {"tipo": "partida_retomada", "codigo": codigo,
            "cor_estado": cor_payload
                if cor_payload and cor_payload["tipo"] == "cor_estado"
                else None,
            "cor_final": cor_payload
                if cor_payload and cor_payload["tipo"] == "cor_final"
                else None,
            "cor": "brancas" if indice == 0 else "pretas",
            "pronta": bool(sala["iniciou"]),
            "fen": tabuleiro.fen(), "lances": _lances_snapshot(sala),
            "turno": "brancas" if tabuleiro.turn == chess.WHITE
                     else "pretas",
            "resultado": "", "modo": modo,
            "partida_id": sala.get("partida_id", ""),
            # O jogo nao tem relogio de partida: null honesto,
            # nada de tempo inventado no snapshot.
            "relogios": {"brancas": None, "pretas": None},
            "janela_retomada_seg": JANELA_RETOMADA_SEG,
            "oponente_conectado":
                sala["jogadores"][1 - indice] is not None,
            "token_retomada": _emitir_token_retomada(sala, indice),
            **info_sala(sala, indice)}

async def _finalizar_abandono_expirado(codigo, sala, saiu):
    """Janela de retomada esgotada (ou sair_partida): ai sim valem
    as regras antigas de abandono, iguais as de antes da
    reconexao. Idempotente: partida ja encerrada nao refaz nada."""
    if salas.get(codigo) is not sala or sala["encerrada"]:
        return
    _garantir_retomada(sala)
    for i in (0, 1):
        tarefa = sala["tarefas_retomada"][i]
        if tarefa is not None:
            try:
                atual = asyncio.current_task()
            except RuntimeError:
                atual = None
            if tarefa is not atual and not tarefa.done():
                tarefa.cancel()
            sala["tarefas_retomada"][i] = None
    if not sala["iniciou"]:
        # Sala de espera sem oponente: assento expirado/saida
        # apaga a sala (ninguem ficou esperando nela).
        if all(j is None for j in sala["jogadores"]):
            _cancelar_cores(sala)
            salas.pop(codigo, None)
        return
    if not _cores_finalizadas(sala):
        # Saiu ainda na escolha de cor: partida nunca liberou,
        # entao nao credita patente/moeda nem conta piedade.
        sala["encerrada"] = True
        _cancelar_cores(sala)
        for jogador in sala["jogadores"]:
            if jogador is not None:
                await enviar(jogador, {"tipo": "oponente_saiu"})
        if all(j is None for j in sala["jogadores"]):
            _cancelar_bot(sala)
            salas.pop(codigo, None)
        return
    if sala.get("ranqueada") and not sala.get("ranqueada_creditada"):
        _finalizar_abandono(sala, saiu)
    else:
        sala["encerrada"] = True
    if not sala["recompensada"] \
            and len(sala["tabuleiro"].move_stack) >= ABANDONO_MIN_LANCES:
        sala["recompensada"] = True
        for i, jogador in enumerate(sala["jogadores"]):
            if jogador is not None and _pode_recompensar(sala, i):
                asyncio.create_task(_recompensar(
                    jogador, sala["uids"][i], sala["partida_id"],
                    "online", "vitoria"))
    if not sala.get("ranqueada") \
            and len(sala["tabuleiro"].move_stack) >= ONLINE_MIN_LANCES:
        res = ["derrota", "vitoria"] if saiu == 0 \
            else ["vitoria", "derrota"]
        _agendar_piedade(sala, res, "")
    revanche = sala.get("revanche")
    if revanche:
        sala["revanche"] = None
        tarefa = revanche.get("tarefa")
        if tarefa:
            tarefa.cancel()
        for jogador in sala["jogadores"]:
            if jogador is not None:
                await enviar(jogador, {
                    "tipo": "revanche_recusada",
                    "motivo": "oponente_saiu",
                    "mensagem": "O oponente saiu."})
    for jogador in sala["jogadores"]:
        if jogador is not None:
            await enviar(jogador, {"tipo": "oponente_saiu"})
    if all(j is None for j in sala["jogadores"]):
        _cancelar_bot(sala)
        _cancelar_cores(sala)
        salas.pop(codigo, None)

async def _expirar_retomada(codigo, sala, indice):
    try:
        await asyncio.sleep(JANELA_RETOMADA_SEG)
    except asyncio.CancelledError:
        return
    if salas.get(codigo) is not sala or sala["encerrada"]:
        return
    _garantir_retomada(sala)
    if sala["jogadores"][indice] is not None:
        return  # voltou dentro da janela
    sala["tarefas_retomada"][indice] = None
    await _finalizar_abandono_expirado(codigo, sala, indice)

def _agendar_expiracao_retomada(codigo, sala, indice):
    _garantir_retomada(sala)
    antiga = sala["tarefas_retomada"][indice]
    if antiga is not None and not antiga.done():
        antiga.cancel()
    sala["desconectado_em"][indice] = time.monotonic()
    sala["tarefas_retomada"][indice] = asyncio.create_task(
        _expirar_retomada(codigo, sala, indice))

def novo_codigo():
    # Codigo nao previsivel: secrets, 8 caracteres.
    alfabeto = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"
    while True:
        codigo = "".join(secrets.choice(alfabeto) for _ in range(8))
        if codigo not in salas:
            return codigo

def para_casa(col, lin):
    return chess.square(col, 7 - lin)

async def enviar(ws, dados):
    try:
        await ws.send(json.dumps(dados))
    except Exception:
        pass

async def tratar(ws):
    # Estado da conexao num dict: a fila ranqueada pareia dois
    # jogadores a partir do handler de UM deles e precisa gravar
    # codigo/cor no outro. As variaveis locais sincronizam com o
    # dict no inicio de cada mensagem e de volta no fim (toda
    # branch que muda estado cai no fim do laco, sem continue).
    estado = {"codigo": None, "cor": None, "uid": None, "provedor": "",
              "nome": "", "genero": "M", "presenca": False,
              "dev_tentativas": [],
              # Teto de leituras sistema simultaneas nesta conexao
              # (mutacoes serializam por uid, ver _tratar_sistema).
              "_sem_leitura": asyncio.Semaphore(8)}
    conexoes[ws] = estado
    codigo = None
    cor = None  # True = brancas, False = pretas
    uid = None  # conta Firebase autenticada (recompensa), opcional
    tempos = []
    try:
        async for msg in ws:
            codigo, cor, uid = estado["codigo"], estado["cor"], estado["uid"]
            inicio = (codigo, cor, uid)
            agora = time.monotonic()
            tempos = [t for t in tempos if agora - t < RATE_JANELA]
            if len(tempos) >= RATE_MAX:
                await enviar(ws, {"tipo": "erro", "mensagem": "Muitas mensagens, espera um pouco"})
                continue
            tempos.append(agora)
            if len(msg) > MAX_MSG:
                await enviar(ws, {"tipo": "erro", "mensagem": "Mensagem grande demais"})
                continue
            try:
                dados = json.loads(msg)
            except (ValueError, TypeError):
                await enviar(ws, {"tipo": "erro", "mensagem": "JSON inválido"})
                continue
            if not isinstance(dados, dict):
                continue
            tipo = dados.get("tipo")
            if tipo in ("criar", "entrar") and codigo is not None \
                    and codigo in salas \
                    and not salas[codigo]["encerrada"]:
                await enviar(ws, {"tipo": "erro", "mensagem": "Já estás numa sala"})
            elif tipo in ("criar", "entrar") and any(
                    e["ws"] is ws
                    for e in fila_ranqueada + fila_classico):
                await enviar(ws, {"tipo": "erro",
                    "mensagem": "Sai da fila primeiro"})
            elif tipo == "criar":
                if len(salas) >= MAX_SALAS:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Servidor cheio"})
                    continue
                if dados.get("token"):
                    identidade = await asyncio.to_thread(
                        validar_identidade, dados["token"])
                    uid = _registrar_identidade(
                        estado, identidade) or uid
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if ban:
                    await enviar(ws, {"tipo": "erro", "motivo": "banido",
                                      "mensagem": mensagem_banimento(ban)})
                    continue
                cor_presets, cor_erro = \
                    await _validar_cor_presets_entrada(
                        dados, uid, estado.get("provedor", ""))
                if cor_erro:
                    await enviar(ws, {"tipo": "cor_erro",
                        "motivo": cor_erro,
                        "mensagem": _mensagem_cor(cor_erro)})
                    continue
                _sair_sala_encerrada(ws, estado)
                codigo = novo_codigo()
                # Cor sorteada (cliente novo manda nome/genero; cliente
                # antigo, sem nome, mantem o comportamento antigo:
                # criador de brancas).
                cor = secrets.choice([True, False]) if "nome" in dados else True
                indice = 0 if cor else 1
                jogadores = [None, None]; jogadores[indice] = ws
                perfis = [None, None]; perfis[indice] = perfil_de(dados)
                uids = [None, None]; uids[indice] = uid
                pendentes = [None, None]
                pendentes[indice] = cor_presets
                salas[codigo] = {"codigo": codigo,
                                 "jogadores": jogadores, "perfis": perfis,
                                 "uids": uids, "ranqueada": False,
                                 "cores": None,
                                 "cor_presets_pendentes": pendentes,
                                 "classico": False, "bot": None,
                                 "revanche": None,
                                 "provedores": [estado.get("provedor", "")
                                                if i == indice else ""
                                                for i in (0, 1)],
                                 "capturas": [[], []],
                                 "partida_id": secrets.token_hex(16),
                                 "recompensada": False,
                                 "tabuleiro": chess.Board(),
                                 "iniciou": False, "encerrada": False}
                await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                  "cor": "brancas" if cor else "pretas",
                                  "pronta": False,
                                  "fen": salas[codigo]["tabuleiro"].fen(),
                                  "token_retomada":
                                      _emitir_token_retomada(
                                          salas[codigo], indice),
                                  "janela_retomada_seg":
                                      JANELA_RETOMADA_SEG,
                                  **info_sala(salas[codigo], indice)})
            elif tipo == "entrar":
                if dados.get("token"):
                    identidade = await asyncio.to_thread(
                        validar_identidade, dados["token"])
                    uid = _registrar_identidade(
                        estado, identidade) or uid
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if ban:
                    await enviar(ws, {"tipo": "erro", "motivo": "banido",
                                      "mensagem": mensagem_banimento(ban)})
                    continue
                alvo = str(dados.get("codigo", "")).strip().upper()[:8]
                sala = salas.get(alvo)
                # Assento livre = NUNCA ocupado (perfil None): quem
                # desconectou (esperando ou no meio da partida) tem
                # o assento reservado pra retomada, e terceiro com o
                # codigo nao toma o lugar dele.
                livre = None
                if sala and not sala["iniciou"]:
                    for i in (0, 1):
                        if sala["perfis"][i] is None:
                            livre = i
                cor_presets, cor_erro = \
                    await _validar_cor_presets_entrada(
                        dados, uid, estado.get("provedor", ""))
                if cor_erro:
                    await enviar(ws, {"tipo": "cor_erro",
                        "motivo": cor_erro,
                        "mensagem": _mensagem_cor(cor_erro)})
                elif sala and livre is not None:
                    _sair_sala_encerrada(ws, estado)
                    codigo = alvo
                    sala["jogadores"][livre] = ws
                    perfil_entra = perfil_de(dados)
                    sala["uids"][livre] = uid
                    sala.setdefault("provedores", ["", ""])
                    sala["provedores"][livre] = estado.get("provedor", "")
                    outro = 1 - livre
                    base = sala["perfis"][outro] or perfil_entra
                    # Os dois perfis publicos em paralelo (cache +
                    # batchGet dentro de _perfil_publico_sync).
                    (sala["perfis"][livre],
                     sala["perfis"][outro]) = await asyncio.gather(
                        asyncio.to_thread(
                            _perfil_publico_sync, uid,
                            perfil_entra["nome"],
                            perfil_entra["genero"]),
                        asyncio.to_thread(
                            _perfil_publico_sync, sala["uids"][outro],
                            base["nome"], base["genero"]))
                    sala["iniciou"] = True
                    sala.setdefault("codigo", codigo)
                    sala.setdefault("cor_presets_pendentes",
                                    [None, None])
                    if cor_presets:
                        sala["cor_presets_pendentes"][livre] = \
                            cor_presets
                    _inicializar_cores_sala(codigo, sala)
                    cor = livre == 0
                    await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                      "cor": "brancas" if cor else "pretas",
                                      "pronta": True,
                                      "fen": sala["tabuleiro"].fen(),
                                      "token_retomada":
                                          _emitir_token_retomada(
                                              sala, livre),
                                      "janela_retomada_seg":
                                          JANELA_RETOMADA_SEG,
                                      **info_sala(sala, livre)})
                    outro_ws = sala["jogadores"][1 - livre]
                    if outro_ws is not None:
                        await enviar(outro_ws,
                                     {"tipo": "oponente_entrou",
                                      "codigo": codigo,
                                      "cor": "brancas"
                                             if livre == 1 else "pretas",
                                      "pronta": True,
                                      "fen": sala["tabuleiro"].fen(),
                                      "token_retomada":
                                          _emitir_token_retomada(
                                              sala, 1 - livre),
                                      "janela_retomada_seg":
                                          JANELA_RETOMADA_SEG,
                                      **info_sala(sala, 1 - livre)})
                    await _enviar_cor_estado(codigo, sala)
                else:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Sala não encontrada ou cheia"})
            elif tipo == "retomar":
                # Reconexao: codigo + token do assento (+ token da
                # conta, se houver). Token errado nao revela nada;
                # assento conectado nao e tomado; janela vencida ou
                # partida encerrada = retomada_erro honesto.
                alvo = str(dados.get("codigo", "")).strip().upper()[:8]
                sala = salas.get(alvo)
                token_ret = str(dados.get("token_retomada", ""))[:128]
                indice = None
                if sala is not None and token_ret:
                    _garantir_retomada(sala)
                    hash_ret = hashlib.sha256(
                        token_ret.encode()).hexdigest()
                    for i in (0, 1):
                        guardado = sala["retomada_hashes"][i]
                        if guardado and hmac.compare_digest(
                                guardado, hash_ret):
                            indice = i
                if sala is None or indice is None:
                    await enviar(ws, {"tipo": "retomada_erro",
                        "motivo": "recusada",
                        "mensagem": "Não consegui retomar a partida. "
                                    "Ela pode ter expirado ou "
                                    "encerrado."})
                elif sala["encerrada"]:
                    await enviar(ws, {"tipo": "retomada_erro",
                        "motivo": "encerrada",
                        "mensagem": "Essa partida já encerrou."})
                elif sala["jogadores"][indice] is not None:
                    await enviar(ws, {"tipo": "retomada_erro",
                        "motivo": "assento_ocupado",
                        "mensagem": "Esse assento já está conectado."})
                elif codigo is not None and codigo in salas \
                        and not salas[codigo]["encerrada"]:
                    await enviar(ws, {"tipo": "retomada_erro",
                        "motivo": "ja_em_partida",
                        "mensagem": "Já estás numa partida."})
                else:
                    _garantir_retomada(sala)
                    caiu_em = sala["desconectado_em"][indice]
                    expirada = caiu_em is not None and \
                        time.monotonic() - caiu_em > JANELA_RETOMADA_SEG
                    uid_ret = None
                    if dados.get("token"):
                        identidade_ret = await asyncio.to_thread(
                            validar_identidade, dados["token"])
                        uid_ret = _registrar_identidade(
                            estado, identidade_ret)
                    if expirada:
                        await _finalizar_abandono_expirado(
                            alvo, sala, indice)
                        await enviar(ws, {"tipo": "retomada_erro",
                            "motivo": "expirada",
                            "mensagem": "A janela pra retomar a "
                                        "partida expirou."})
                    elif dados.get("token") and not uid_ret:
                        await enviar(ws, {"tipo": "retomada_erro",
                            "motivo": "sem_login",
                            "mensagem": "Sessão inválida. Entra de "
                                        "novo pra retomar."})
                    elif sala["uids"][indice] and uid_ret \
                            and uid_ret != sala["uids"][indice]:
                        await enviar(ws, {"tipo": "retomada_erro",
                            "motivo": "recusada",
                            "mensagem": "Não consegui retomar a "
                                        "partida."})
                    else:
                        ban = await asyncio.to_thread(
                            verificar_banimento,
                            sala["uids"][indice] or uid_ret) \
                            if (sala["uids"][indice] or uid_ret) else None
                        if ban:
                            await enviar(ws, {
                                "tipo": "retomada_erro",
                                "motivo": "banido",
                                "mensagem": mensagem_banimento(ban)})
                        else:
                            tarefa = sala["tarefas_retomada"][indice]
                            if tarefa is not None and not tarefa.done():
                                tarefa.cancel()
                            sala["tarefas_retomada"][indice] = None
                            sala["desconectado_em"][indice] = None
                            _sair_sala_encerrada(ws, estado)
                            sala["jogadores"][indice] = ws
                            if uid_ret and not sala["uids"][indice]:
                                sala["uids"][indice] = uid_ret
                            uid = sala["uids"][indice] or uid
                            codigo, cor = alvo, indice == 0
                            _remover_presenca(ws, estado)
                            estado["codigo"] = codigo
                            estado["cor"] = cor
                            estado["uid"] = uid
                            await enviar(ws, _snapshot_retomada(
                                alvo, sala, indice))
                            if sala["iniciou"]:
                                _inicializar_cores_sala(alvo, sala)
                                await enviar(ws, _cor_payload_para(
                                    sala, indice))
                            outro_ws = sala["jogadores"][1 - indice]
                            if outro_ws is not None:
                                await enviar(outro_ws, {
                                    "tipo": "oponente_reconectou"})
            elif tipo == "sair_partida":
                # Saida de proposito (voltar ao menu): abandono
                # imediato pelas regras existentes, sem janela de
                # retomada segurando o oponente.
                sala = salas.get(codigo) if codigo else None
                meu = None
                if sala is not None:
                    for i, jogador in enumerate(sala["jogadores"]):
                        if jogador is ws:
                            meu = i
                if sala is not None and meu is not None:
                    sala["jogadores"][meu] = None
                    _garantir_retomada(sala)
                    sala["retomada_hashes"][meu] = None
                    if sala["encerrada"]:
                        revanche = sala.get("revanche")
                        if revanche:
                            sala["revanche"] = None
                            tarefa = revanche.get("tarefa")
                            if tarefa:
                                tarefa.cancel()
                            for jogador in sala["jogadores"]:
                                if jogador is not None:
                                    await enviar(jogador, {
                                        "tipo": "revanche_recusada",
                                        "motivo": "oponente_saiu",
                                        "mensagem": "O oponente saiu."})
                        for jogador in sala["jogadores"]:
                            if jogador is not None:
                                await enviar(jogador,
                                             {"tipo": "oponente_saiu"})
                        if all(j is None for j in sala["jogadores"]):
                            _cancelar_bot(sala)
                            _cancelar_cores(sala)
                            salas.pop(codigo, None)
                    elif sala["iniciou"]:
                        await _finalizar_abandono_expirado(
                            codigo, sala, meu)
                    else:
                        sala["perfis"][meu] = None
                        sala["uids"][meu] = None
                        if all(j is None for j in sala["jogadores"]):
                            salas.pop(codigo, None)
                    codigo, cor = None, None
                    estado["codigo"] = None
                    estado["cor"] = None
                await enviar(ws, {"tipo": "saiu_partida", "ok": True})
            elif tipo == "autenticar":
                # Presenca: nome/genero opcionais registram uid ->
                # conexoes online (push de amigos/correio). Banido:
                # ok=false, banido=true, sem presenca.
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if identidade:
                    if uid and uid != identidade["uid"]:
                        _remover_presenca(ws, estado)
                    uid = identidade["uid"]
                    _registrar_identidade(estado, identidade)
                if dados.get("nome"):
                    perfil = perfil_de(dados)
                    estado["nome"] = perfil["nome"]
                    estado["genero"] = perfil["genero"]
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if ban:
                    _remover_presenca(ws, estado)
                    await enviar(ws, {"tipo": "autenticado", "ok": False,
                        "banido": True,
                        "mensagem": mensagem_banimento(ban)})
                elif not uid:
                    await enviar(ws, {"tipo": "autenticado", "ok": False,
                        "banido": False,
                        "mensagem": "Sessão inválida. Entra de novo."})
                else:
                    if codigo in salas and cor is not None \
                            and not salas[codigo]["encerrada"]:
                        salas[codigo]["uids"][0 if cor else 1] = uid
                    else:
                        if codigo in salas and cor is not None:
                            salas[codigo]["uids"][0 if cor else 1] = uid
                        _registrar_presenca(ws, estado, uid)
                    # carteira zerada + pack padrao, se faltarem
                    asyncio.create_task(
                        asyncio.to_thread(garantir_conta, uid))
                    await enviar(ws, {"tipo": "autenticado", "ok": True,
                        "banido": False, "mensagem": ""})
                    # Resumo (pedidos/correio) assincrono, DEPOIS do
                    # autenticado: badge do lobby sem atrasar login.
                    asyncio.create_task(
                        _enviar_resumo_sistemas(ws, uid))
            elif tipo == "recompensa_bot":
                # Relato do cliente (partida local): exige conta e
                # partida minima; teto/cooldown/idempotencia em
                # creditar(). Convidado local nem chega aqui (sem
                # token, o cliente credita so no saldo local).
                if dados.get("token"):
                    identidade = await asyncio.to_thread(
                        validar_identidade, dados["token"])
                    uid = _registrar_identidade(
                        estado, identidade) or uid
                partida_id = str(dados.get("partida_id", ""))
                resultado = str(dados.get("resultado", ""))
                dificuldade = str(dados.get("dificuldade", "medio"))
                # detalhe_resultado="afogamento": empate por
                # stalemate contra o bot (evento afogar_rei).
                detalhe = str(dados.get("detalhe_resultado", ""))[:32]
                lances = dados.get("lances"); duracao = dados.get("duracao_seg")
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if ban:
                    await enviar(ws, {"tipo": "recompensa", "origem": "bot",
                        "partida_id": partida_id, "creditado": False,
                        "motivo": "banido", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None,
                        "mensagem": mensagem_banimento(ban)})
                elif not uid:
                    await enviar(ws, {"tipo": "recompensa", "origem": "bot",
                        "partida_id": partida_id, "creditado": False,
                        "motivo": "sem_login", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                elif not PARTIDA_ID_RE.match(partida_id) \
                        or resultado not in ("vitoria", "empate", "derrota") \
                        or dificuldade not in ("facil", "medio", "dificil") \
                        or type(lances) is not int or type(duracao) is not int \
                        or lances < BOT_MIN_LANCES \
                        or duracao < BOT_MIN_DURACAO_SEG:
                    await enviar(ws, {"tipo": "recompensa", "origem": "bot",
                        "partida_id": partida_id, "creditado": False,
                        "motivo": "partida_curta", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                else:
                    r = await _recompensar(ws, uid, partida_id, "bot",
                                           resultado, dificuldade)
                    # Progresso de evento so com credito aceito
                    # (teto/cooldown/minimos anti-farm valem) e
                    # idempotente por partida_id no registro.
                    if r and r.get("creditado"):
                        await asyncio.to_thread(
                            registrar_eventos_bot, uid, partida_id,
                            resultado, dificuldade, detalhe)
            elif tipo == "migrar_local":
                # Migracao do saldo local nao-verificado (conta que
                # nasceu offline). Token exigido NA mensagem; valores
                # sao relato do cliente, teto/idempotencia em
                # migrar_local(). Paga nao migra nunca.
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if not identidade:
                    await enviar(ws, {"tipo": "migracao", "ok": False,
                        "motivo": "sem_login", "gratis_delta": 0,
                        "xp_delta": 0, "carteira": None})
                else:
                    uid = identidade["uid"]
                    _registrar_identidade(estado, identidade)
                    gratis_local = dados.get("gratis")
                    xp_local = dados.get("xp")
                    if type(gratis_local) is not int \
                            or type(xp_local) is not int:
                        await enviar(ws, {"tipo": "migracao", "ok": False,
                            "motivo": "valores_invalidos",
                            "gratis_delta": 0, "xp_delta": 0,
                            "carteira": None})
                    else:
                        r = await asyncio.to_thread(
                            migrar_local, uid, gratis_local, xp_local)
                        await enviar(ws, {"tipo": "migracao", **r})
            elif tipo == "comprar_skin":
                # Loja: token no pedido ou conta ja autenticada nesta
                # conexao. Preco/saldo/posse decidem no servidor
                # (comprar()); aqui so autentica e repassa o veredito.
                if dados.get("token"):
                    identidade = await asyncio.to_thread(
                        validar_identidade, dados["token"])
                    uid = _registrar_identidade(
                        estado, identidade) or uid
                skin_id = str(dados.get("skin_id", ""))[:64]
                moeda = str(dados.get("moeda", ""))[:16]
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if ban:
                    await enviar(ws, {"tipo": "compra", "skin_id": skin_id,
                        "ok": False, "motivo": "banido",
                        "gratis_delta": 0, "paga_delta": 0,
                        "carteira": None,
                        "mensagem": mensagem_banimento(ban)})
                elif not uid:
                    await enviar(ws, {"tipo": "compra", "skin_id": skin_id,
                        "ok": False, "motivo": "sem_login",
                        "gratis_delta": 0, "paga_delta": 0,
                        "carteira": None})
                else:
                    r = await asyncio.to_thread(comprar, uid, skin_id, moeda)
                    await enviar(ws, {"tipo": "compra",
                                      "skin_id": skin_id, **r})
            elif tipo == "ranqueada_entrar":
                # Token exigido NA mensagem (nao herda identidade
                # anterior da conexao): sem token valido, sem fila.
                identidade = await asyncio.to_thread(
                    validar_identidade, dados.get("token", ""))
                if identidade:
                    uid = identidade["uid"]
                    _registrar_identidade(estado, identidade)
                perfil = perfil_de(dados)
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if identidade else None
                if not identidade:
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "sem_login",
                        "mensagem": "Entra com a tua conta Google pra jogar a ranqueada."})
                elif estado["provedor"] != "google.com":
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "convidado",
                        "mensagem": "A ranqueada é só para contas Google. Convidado não joga ranqueada — entra com Google pra subir de patente."})
                elif ban:
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "banido",
                        "mensagem": mensagem_banimento(ban)})
                elif codigo is not None and codigo in salas \
                        and not salas[codigo]["encerrada"]:
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "ja_em_partida",
                        "mensagem": "Já estás numa partida."})
                elif any(e["ws"] is ws or e["uid"] == uid
                         for e in fila_ranqueada + fila_classico):
                    await enviar(ws, {"tipo": "ranqueada_erro",
                        "motivo": "ja_na_fila",
                        "mensagem": "Já estás numa fila."})
                else:
                    await _abandonar_salas_ranqueadas_do_uid(uid, ws)
                    _sair_sala_encerrada(ws, estado)
                    codigo, cor = None, None
                    entrada = await _nova_entrada_fila(
                        ws, estado, uid, "google.com", perfil,
                        "ranqueada")
                    cor_presets, cor_erro = \
                        _validar_cor_presets_perfil(
                            dados, uid, entrada["perfil"],
                            "google.com")
                    if cor_erro:
                        await enviar(ws, {
                            "tipo": "ranqueada_erro",
                            "motivo": cor_erro,
                            "mensagem": _mensagem_cor(cor_erro)})
                    else:
                        entrada["cor_presets"] = cor_presets
                        fila_ranqueada.append(entrada)
                    if entrada in fila_ranqueada:
                        await _tentar_parear_ranqueada()
                    if entrada in fila_ranqueada:
                        _agendar_bot_fila(entrada, "ranqueada")
                    # pareado: o estado ganhou codigo/cor na fila
                    codigo, cor = estado["codigo"], estado["cor"]
                    if entrada in fila_ranqueada:
                        await enviar(ws, {"tipo": "ranqueada_fila",
                            "posicao": fila_ranqueada.index(entrada) + 1,
                            "esperando": True})
            elif tipo == "ranqueada_sair":
                saiu = _remover_da_fila(fila_ranqueada, ws)
                await enviar(ws, {"tipo": "ranqueada_saiu", "ok": saiu})
            elif tipo == "classico_entrar":
                # Fila casual: convidado sem token entra com nome;
                # token presente e validado e invalido recusa (nao
                # rebaixa pra convidado). Sem token, herda a conta
                # ja autenticada nesta conexao, se houver.
                perfil = perfil_de(dados)
                nome_bruto = str(dados.get("nome", "")).strip()
                identidade = None
                if dados.get("token"):
                    identidade = await asyncio.to_thread(
                        validar_identidade, dados["token"])
                    if identidade:
                        uid = identidade["uid"]
                        _registrar_identidade(estado, identidade)
                provedor = estado.get("provedor", "") if uid else ""
                ban = await asyncio.to_thread(verificar_banimento, uid) \
                    if uid else None
                if not NOME_RE.match(nome_bruto):
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "nome_invalido",
                        "mensagem": "Nome de 3 a 8 letras, números, _ ou - pra entrar no clássico."})
                elif dados.get("token") and not identidade:
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "sem_login",
                        "mensagem": "Sessão inválida. Entra de novo ou joga como convidado sem token."})
                elif ban:
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "banido",
                        "mensagem": mensagem_banimento(ban)})
                elif codigo is not None and codigo in salas \
                        and not salas[codigo]["encerrada"]:
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "ja_em_partida",
                        "mensagem": "Já estás numa partida."})
                elif any(e["ws"] is ws
                         or (uid and e["uid"] == uid)
                         for e in fila_classico + fila_ranqueada):
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "ja_na_fila",
                        "mensagem": "Já estás numa fila."})
                elif len(salas) >= MAX_SALAS:
                    await enviar(ws, {"tipo": "classico_erro",
                        "motivo": "servidor_cheio",
                        "mensagem": "Servidor cheio, tenta de novo já já."})
                else:
                    _sair_sala_encerrada(ws, estado)
                    codigo, cor = None, None
                    entrada = await _nova_entrada_fila(
                        ws, estado, uid, provedor, perfil, "classico")
                    cor_presets, cor_erro = \
                        _validar_cor_presets_perfil(
                            dados, uid, entrada["perfil"], provedor)
                    if cor_erro:
                        await enviar(ws, {
                            "tipo": "classico_erro",
                            "motivo": cor_erro,
                            "mensagem": _mensagem_cor(cor_erro)})
                    else:
                        entrada["cor_presets"] = cor_presets
                        fila_classico.append(entrada)
                        await _tentar_parear_classico()
                    codigo, cor = estado["codigo"], estado["cor"]
                    if entrada in fila_classico:
                        _agendar_bot_fila(entrada, "classico")
                        await enviar(ws, {"tipo": "classico_fila",
                            "posicao": fila_classico.index(entrada) + 1,
                            "esperando": True})
            elif tipo == "classico_sair":
                saiu = _remover_da_fila(fila_classico, ws)
                await enviar(ws, {"tipo": "classico_saiu", "ok": saiu})
            elif tipo in ("revanche_pedir", "revanche_responder"):
                await _tratar_revanche(ws, estado, dados)
                codigo, cor, uid = (estado["codigo"], estado["cor"],
                                    estado["uid"])
            elif tipo == "sistema":
                # Concorrente: leitura sistema nao espera mutacao/
                # heartbeat (nem trava lance/fila desta conexao).
                # Mutacoes do mesmo uid serializam em
                # _tratar_sistema; amigo_aceitar_convite mexe no
                # estado (codigo/cor/uid) de dentro da tarefa, e o
                # write-back no fim do laco so grava o que ESTA
                # mensagem mudou, sem apagar o que a tarefa gravou.
                asyncio.create_task(
                    _sistema_na_conexao(ws, estado, dados))
            elif tipo == "dev":
                await _tratar_dev(ws, estado, dados)
            elif tipo in ("cor_estado", "cor_escolher", "cor_pedir",
                          "cor_pedido_responder", "cor_confirmar",
                          "cor_presets"):
                await _tratar_cor(ws, estado, dados)
                codigo, cor, uid = (estado["codigo"], estado["cor"],
                                    estado["uid"])
            elif tipo == "lance" and codigo in salas:
                sala = salas[codigo]
                if cor is None:
                    await enviar(ws, {"tipo": "erro",
                                      "mensagem": "Não estás nesta sala"})
                else:
                    erro = await _aplicar_lance(
                        codigo, sala, 0 if cor else 1,
                        dados.get("de"), dados.get("para"),
                        str(dados.get("promocao", "dama")).lower())
                    if erro:
                        await enviar(ws, {"tipo": "erro",
                                          "mensagem": erro})
            # So grava de volta o que esta mensagem mudou: tarefa
            # sistema concorrente pode ter atualizado codigo/cor/
            # uid no estado (convite aceito, token) entretanto.
            for campo, valor, antes in (
                    ("codigo", codigo, inicio[0]),
                    ("cor", cor, inicio[1]),
                    ("uid", uid, inicio[2])):
                if valor != antes:
                    estado[campo] = valor
    except websockets.ConnectionClosed:
        pass
    finally:
        _remover_da_fila(fila_ranqueada, ws)
        _remover_da_fila(fila_classico, ws)
        conexoes.pop(ws, None)
        _remover_presenca(ws, estado)
        await _cancelar_convites_do_uid(estado.get("uid"))
        codigo, cor, uid = estado["codigo"], estado["cor"], estado["uid"]
        if codigo in salas:
            sala = salas[codigo]
            meu = None
            for i, jogador in enumerate(sala["jogadores"]):
                if jogador is ws:
                    meu = i
                    sala["jogadores"][i] = None
            if meu is None:
                pass  # ja saiu via sair_partida/retomada: nada a fazer
            elif not sala["encerrada"]:
                # Queda (nao saida de proposito): assento reservado
                # pela janela de retomada, partida NAO encerra e
                # abandono/recompensa/piedade so valem se a janela
                # expirar sem reconexao (_expirar_retomada). Vale
                # classico/personalizada/amigos/ranqueada e tambem
                # sala de espera ainda sem oponente.
                _agendar_expiracao_retomada(codigo, sala, meu)
                outro = sala["jogadores"][1 - meu]
                if outro is not None:
                    await enviar(outro, {
                        "tipo": "oponente_desconectou",
                        "janela_seg": JANELA_RETOMADA_SEG,
                        "mensagem": "O oponente desconectou. "
                                    "Esperando ele reconectar..."})
            else:
                # Partida ja encerrada: revanche pendente morre e o
                # outro e avisado, como antes.
                revanche = sala.get("revanche")
                if revanche:
                    sala["revanche"] = None
                    tarefa = revanche.get("tarefa")
                    if tarefa:
                        tarefa.cancel()
                    for jogador in sala["jogadores"]:
                        if jogador is not None:
                            await enviar(jogador, {
                                "tipo": "revanche_recusada",
                                "motivo": "oponente_saiu",
                                "mensagem": "O oponente saiu."})
                for jogador in sala["jogadores"]:
                    if jogador is not None:
                        await enviar(jogador, {"tipo": "oponente_saiu"})
                if all(j is None for j in sala["jogadores"]):
                    _cancelar_bot(sala)
                    _cancelar_cores(sala)
                    del salas[codigo]

def _casa_valida(casa):
    # [col, lin] de inteiros 0-7 (bool e float de JSON nao servem).
    if not isinstance(casa, (list, tuple)) or len(casa) != 2:
        raise ValueError
    col, lin = casa
    if type(col) is not int or type(lin) is not int \
            or not (0 <= col <= 7 and 0 <= lin <= 7):
        raise ValueError
    return [col, lin]

def _eh_promocao(tabuleiro, de, para):
    peca = tabuleiro.piece_at(para_casa(de[0], de[1]))
    return peca is not None and peca.piece_type == chess.PAWN and para[1] in (0, 7)

# ================= Economia: carteira, XP, recompensas =================
# Valores modestos e documentados (ECONOMIA.md). Moeda grátis (GoldCoins) é a
# unica ganha jogando; moeda paga (ChessCoins) nunca é concedida por partida
# (so compra futura, desligada). Conversao em compras/giros futuros:
# 1 paga = 10 gratis (helper no cliente, conta.gd).
PROJETO_FIREBASE = os.environ.get("FIREBASE_PROJECT_ID", "chess-lands-66a8b")
RECOMPENSAS = {
    # origem: participacao/vitoria/empate em (gratis, xp); derrota =
    # so participacao. Bot: vitoria varia com a dificuldade.
    "online": {"participacao": (10, 20), "vitoria": (15, 30), "empate": (5, 10)},
    "bot": {"participacao": (5, 10), "empate": (3, 5),
            "vitoria": {"facil": (5, 15), "medio": (10, 15), "dificil": (15, 15)}},
}
BOT_TETO_DIA = 10        # recompensas de bot por dia (UTC), por conta
ONLINE_TETO_DIA = 20     # idem online (anti-farm com contas combinadas)
BOT_COOLDOWN_SEG = 120   # minimo entre duas recompensas de bot
BOT_MIN_LANCES = 10      # meios-lances minimos relatados (bot)
BOT_MIN_DURACAO_SEG = 45 # duracao minima relatada (bot)
ONLINE_MIN_LANCES = 10   # meios-lances validados pelo servidor
ABANDONO_MIN_LANCES = 20 # vitoria por abandono so apos isso
PARTIDA_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
PECAS = ["rei", "dama", "torre", "bispo", "cavalo", "peao"]  # pack padrao

# Loja dinamica: catalogo de venda DO SERVIDOR e a fonte da
# verdade (preco, ativo/inativo, ordem, destaque, raridade, pack,
# peca, nome). O jogo so espelha/sincroniza via GET
# /loja-catalogo.json ao abrir a loja (cache local + fallback
# embutido offline) e exibe so skin ATIVA que ja exista na base
# dele (skins.gd); skin desconhecida no cliente e ignorada.
# Skin ja interna mas fora da loja entra/sai/muda de preco SO
# mudando o servidor, sem atualizar o jogo: editar SKINS_VENDA
# abaixo (deploy do servidor) OU o arquivo opcional
# catalogo-loja.json ao lado deste servidor.py — ele e relido
# quando o mtime muda, sem restart. Formato do arquivo:
# {"itens": [{"id": "natal_rei", "ativo": false},
#            {"id": "natal_dama", "preco_gratis": 600,
#             "preco_paga": 60, "ordem": 1, "destaque": true}]}
# Entrada parcial mescla sobre a base pelo id; entrada nova
# precisa dos campos completos. Compra valida por ESTE catalogo
# (preco do cliente nunca e aceito; inativa = fora_da_loja).
# Custo sempre em gratis; paga cobre PAGA_VALE_GRATIS cada e so
# entra depois de esgotar o gratis (plano gratis-primeiro).
PAGA_VALE_GRATIS = 10
# Escala oficial de raridades (crescente): normal < verde <
# azul < roxo < dourado < vermelho. Dourado/vermelho = bem
# raros e caros (evento/sazonal). Natal e EVENTO dourado:
# 50 paga por enquanto (500 gratis pelo equivalente 1:10);
# pode aumentar depois so aqui / catalogo-loja.json, sem
# atualizar o jogo. Aliases legados normalizam na leitura:
# comum=normal, raro=azul, epico=roxo, lendario=dourado,
# mitico=vermelho (inventario antigo nao migra).
RARIDADES = ["normal", "verde", "azul", "roxo", "dourado",
             "vermelho"]
RARIDADE_ALIASES = {"comum": "normal", "common": "normal",
                    "raro": "azul", "rara": "azul", "rare": "azul",
                    "epico": "roxo", "épico": "roxo",
                    "epica": "roxo", "épica": "roxo",
                    "epic": "roxo", "lendario": "dourado",
                    "lendário": "dourado", "lendaria": "dourado",
                    "lendária": "dourado", "legendary": "dourado",
                    "mitico": "vermelho", "mítico": "vermelho",
                    "mitica": "vermelho", "mítica": "vermelho",
                    "mythic": "vermelho"}

def normalizar_raridade(valor):
    texto = str(valor or "").strip().lower()
    if texto in RARIDADES:
        return texto
    return RARIDADE_ALIASES.get(texto)

SKINS_VENDA = {
    "natal_dama": {"nome": "Dama de Natal", "peca": "dama",
                   "raridade": "dourado", "pack": "natal",
                   "preco_gratis": 500, "preco_paga": 50,
                   "ativo": True, "ordem": 1, "destaque": True},
    "natal_rei": {"nome": "Rei de Natal", "peca": "rei",
                  "raridade": "dourado", "pack": "natal",
                  "preco_gratis": 500, "preco_paga": 50,
                  "ativo": True, "ordem": 2, "destaque": True},
    # Pack Natal completo (evento anual, dourado, mesmo preco).
    "natal_torre": {"nome": "Torre de Natal", "peca": "torre",
                    "raridade": "dourado", "pack": "natal",
                    "preco_gratis": 500, "preco_paga": 50,
                    "ativo": True, "ordem": 3, "destaque": True},
    "natal_bispo": {"nome": "Bispo de Natal", "peca": "bispo",
                    "raridade": "dourado", "pack": "natal",
                    "preco_gratis": 500, "preco_paga": 50,
                    "ativo": True, "ordem": 4, "destaque": True},
    "natal_cavalo": {"nome": "Cavalo de Natal", "peca": "cavalo",
                     "raridade": "dourado", "pack": "natal",
                     "preco_gratis": 500, "preco_paga": 50,
                     "ativo": True, "ordem": 5, "destaque": True},
    "natal_peao": {"nome": "Peão de Natal", "peca": "peao",
                   "raridade": "dourado", "pack": "natal",
                   "preco_gratis": 500, "preco_paga": 50,
                   "ativo": True, "ordem": 6, "destaque": True},
}
SKIN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
ARQUIVO_CATALOGO_LOJA = Path(__file__).resolve().parent / "catalogo-loja.json"
_catalogo_cache = {"mtime": None, "itens": None}

def _inteiro_valido(valor, minimo=0, maximo=100000000):
    return type(valor) is int and minimo <= valor <= maximo

def _validar_item_loja(skin_id, item):
    """Item completo saneado ou None (entrada invalida e ignorada,
    nunca derruba o catalogo nem a compra das outras skins)."""
    if not SKIN_ID_RE.match(str(skin_id)) or not isinstance(item, dict):
        return None
    raridade = normalizar_raridade(item.get("raridade"))
    if item.get("peca") not in PECAS or raridade is None:
        return None
    if not _inteiro_valido(item.get("preco_gratis")) \
            or not _inteiro_valido(item.get("preco_paga")):
        return None
    if int(item["preco_gratis"]) <= 0 and int(item["preco_paga"]) <= 0:
        return None
    ordem = item.get("ordem", 999)
    if not _inteiro_valido(ordem, -100000, 100000):
        ordem = 999
    return {"id": str(skin_id),
            "nome": str(item.get("nome", skin_id))[:60],
            "peca": item["peca"], "raridade": raridade,
            "pack": str(item.get("pack", ""))[:40],
            "preco_gratis": int(item["preco_gratis"]),
            "preco_paga": int(item["preco_paga"]),
            "ativo": item.get("ativo", True) is True,
            "ordem": int(ordem),
            "destaque": item.get("destaque", False) is True}

def _itens_catalogo_loja():
    """{id: item} base + override catalogo-loja.json (relido por
    mtime). Arquivo ausente/quebrado = so a base, sem erro."""
    try:
        mtime = ARQUIVO_CATALOGO_LOJA.stat().st_mtime
    except OSError:
        mtime = None
    if _catalogo_cache["itens"] is not None \
            and _catalogo_cache["mtime"] == mtime:
        return _catalogo_cache["itens"]
    bruto = {sid: dict(item) for sid, item in SKINS_VENDA.items()}
    if mtime is not None:
        try:
            dados = json.loads(
                ARQUIVO_CATALOGO_LOJA.read_text(encoding="utf-8"))
            entradas = dados.get("itens", []) if isinstance(dados, dict) \
                else []
            if isinstance(entradas, dict):
                entradas = [dict(v, id=k) for k, v in entradas.items()
                            if isinstance(v, dict)]
            for entrada in entradas if isinstance(entradas, list) else []:
                if isinstance(entrada, dict) and entrada.get("id"):
                    sid = str(entrada["id"])
                    mesclado = dict(bruto.get(sid, {}))
                    mesclado.update({k: v for k, v in entrada.items()
                                     if k != "id"})
                    bruto[sid] = mesclado
        except Exception as e:
            print("catalogo-loja.json ignorado:", type(e).__name__, e)
    itens = {}
    for sid, item in bruto.items():
        valido = _validar_item_loja(sid, item)
        if valido:
            itens[sid] = valido
    _catalogo_cache.update(mtime=mtime, itens=itens)
    return itens

def catalogo_loja():
    """Payload publico de GET /loja-catalogo.json: itens ordenados
    (destaque primeiro, depois ordem) + versao (hash do conteudo,
    pro cliente/cache saberem se mudou). Inclui inativas com
    ativo=false pro cliente esconder na hora ao sincronizar."""
    itens = sorted(_itens_catalogo_loja().values(),
                   key=lambda i: (not i["destaque"], i["ordem"], i["id"]))
    versao = hashlib.sha256(json.dumps(
        itens, sort_keys=True).encode()).hexdigest()[:16]
    return {"versao": versao, "itens": itens}

def plano_pagamento(gratis, paga, custo_gratis):
    """(ok, usar_gratis, usar_paga): gratis primeiro, 1 paga = 10
    gratis. Espelho de conta.gd plano_pagamento()."""
    gratis, paga = max(0, int(gratis)), max(0, int(paga))
    if custo_gratis <= 0:
        return True, 0, 0
    usar_gratis = min(gratis, custo_gratis)
    falta = custo_gratis - usar_gratis
    usar_paga = -(-falta // PAGA_VALE_GRATIS)  # teto da divisao
    return usar_paga <= paga, usar_gratis, usar_paga

def decidir_compra(carteira, ja_possui, skin, moeda=""):
    """Puro/testavel: (motivo_recusa|None, nova_carteira,
    usar_gratis, usar_paga). carteira = dict atual ou None.
    moeda "gratis"/"paga" (popup da loja): debita SO essa moeda,
    pelo preco dela na tabela do servidor. "" = cliente antigo,
    plano misto gratis-primeiro."""
    if ja_possui:
        return "ja_possui", carteira, 0, 0
    if skin.get("ativo", True) is not True:
        return "fora_da_loja", carteira, 0, 0
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": "",
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:
        nova.update({k: carteira[k] for k in nova if k in carteira})
    if moeda in ("gratis", "paga"):
        preco = int(skin.get("preco_" + moeda, 0))
        if preco <= 0:
            return "moeda_invalida", carteira, 0, 0
        if int(nova[moeda]) < preco:
            return "saldo_insuficiente", carteira, 0, 0
        usar_gratis = preco if moeda == "gratis" else 0
        usar_paga = preco if moeda == "paga" else 0
        ok = True
    elif moeda:
        return "moeda_invalida", carteira, 0, 0
    else:
        ok, usar_gratis, usar_paga = plano_pagamento(
            nova["gratis"], nova["paga"], int(skin["preco_gratis"]))
    if not ok:
        return "saldo_insuficiente", carteira, 0, 0
    nova["gratis"] = int(nova["gratis"]) - usar_gratis
    nova["paga"] = int(nova["paga"]) - usar_paga
    # Compra tambem da XP de conta: 1 XP por 10 gratis do preco
    # (Dama de Natal 300 -> 30 XP), creditado na mesma transacao.
    nova["xp"] = int(nova["xp"]) + int(skin["preco_gratis"]) // 10
    return None, nova, usar_gratis, usar_paga

def id_transacao_compra(uid, skin_id):
    # Deterministico por uid+skin: retry/repeticao nunca debita 2x
    # (a posse no inventario e a segunda trava, na mesma transacao).
    return hashlib.sha256(f"{uid}:compra:{skin_id}".encode()).hexdigest()[:40]

# Level de conta (formula do dono, 2026-12-18): comeca no 0,
# 0->1 = 500 XP; dai o requisito de cada nivel e 500 x (1 + m),
# com o multiplicador de acrescimo m comecando em 0,3x no 1->2
# (650 XP) e subindo +0,05 por level (1->2: 650, 2->3: 675,
# 3->4: 700, ... +25 XP por level). Teto Lvl 999. XP existente
# continua valendo inteiro — so a leitura do level muda (quem
# tinha XP de level antigo pode cair de numero; nada e apagado).
# Espelho exato em conta.gd (nivel_de_xp/xp_total_para_nivel).
NIVEL_MAXIMO = 999
XP_BASE_NIVEL = 500

def requisito_nivel(nivel):
    """XP pra subir de `nivel` pra nivel+1 (0->1 = 500)."""
    nivel = max(0, int(nivel))
    if nivel == 0:
        return XP_BASE_NIVEL
    # 500 * (1 + 0,3 + 0,05*(nivel-1)), em inteiros: 650 + 25*(nivel-1)
    return 650 + 25 * (nivel - 1)

def xp_total_para_nivel(nivel):
    """XP acumulado minimo pra ESTAR no `nivel` (0..999)."""
    nivel = max(0, min(NIVEL_MAXIMO, int(nivel)))
    if nivel == 0:
        return 0
    # 500 + soma_{k=1}^{nivel-1} (650 + 25*(k-1))
    n = nivel - 1
    return XP_BASE_NIVEL + 650 * n + 25 * n * (n - 1) // 2

def nivel_de_xp(xp):
    xp = max(0, int(xp))
    if xp >= xp_total_para_nivel(NIVEL_MAXIMO):
        return NIVEL_MAXIMO
    # busca binaria no limiar acumulado (formula fechada acima)
    baixo, alto = 0, NIVEL_MAXIMO
    while baixo < alto:
        meio = (baixo + alto + 1) // 2
        if xp_total_para_nivel(meio) <= xp:
            baixo = meio
        else:
            alto = meio - 1
    return baixo

def calcular_recompensa(origem, resultado, dificuldade="medio"):
    """(gratis, xp) da partida; resultado vitoria|empate|derrota."""
    tabela = RECOMPENSAS.get(origem, RECOMPENSAS["bot"])
    gratis, xp = tabela["participacao"]
    if resultado == "vitoria":
        bonus = tabela["vitoria"]
        if isinstance(bonus, dict):
            bonus = bonus.get(dificuldade, bonus["medio"])
        gratis += bonus[0]; xp += bonus[1]
    elif resultado == "empate":
        gratis += tabela["empate"][0]; xp += tabela["empate"][1]
    return gratis, xp

def id_transacao(uid, partida_id):
    # Deterministico: a mesma partida nunca credita duas vezes, nem
    # com retry, nem com os dois lados relatando.
    return hashlib.sha256(f"{uid}:{partida_id}".encode()).hexdigest()[:40]

def _dia_utc(agora):
    return datetime.fromtimestamp(agora, timezone.utc).strftime("%Y-%m-%d")

def decidir_credito(carteira, tx_existe, origem, resultado, dificuldade, agora):
    """Puro/testavel: (motivo_recusa|None, nova_carteira, gratis, xp).
    carteira = dict atual ou None (conta nova). Tetos/cooldown leem os
    contadores gravados na propria carteira (so o servidor escreve)."""
    gratis, xp = calcular_recompensa(origem, resultado, dificuldade)
    if tx_existe:
        return "ja_creditado", carteira, 0, 0
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": _dia_utc(agora),
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:
        nova.update({k: carteira[k] for k in nova if k in carteira})
    if nova["dia"] != _dia_utc(agora):
        nova.update(dia=_dia_utc(agora), bot_hoje=0, online_hoje=0)
    if origem == "bot":
        if nova["bot_hoje"] >= BOT_TETO_DIA:
            return "teto_diario", carteira, 0, 0
        if agora - int(nova["ultimo_bot_em"] or 0) < BOT_COOLDOWN_SEG:
            return "cooldown", carteira, 0, 0
        nova["bot_hoje"] += 1
        nova["ultimo_bot_em"] = int(agora)
    else:
        if nova["online_hoje"] >= ONLINE_TETO_DIA:
            return "teto_diario", carteira, 0, 0
        nova["online_hoje"] += 1
    nova["gratis"] = int(nova["gratis"]) + gratis
    nova["xp"] = int(nova["xp"]) + xp
    nova["paga"] = int(nova["paga"])  # partida nunca concede paga
    return None, nova, gratis, xp

def carteira_publica(carteira):
    # None = carteira desconhecida/nao lida: NUNCA devolver zeros
    # (cliente zeraria o saldo exibido). Recusa com carteira None =
    # cliente mantem o ultimo valor conhecido.
    if not carteira:
        return None
    xp = int(carteira.get("xp", 0))
    return {"gratis": int(carteira.get("gratis", 0)),
            "paga": int(carteira.get("paga", 0)), "xp": xp,
            "nivel": nivel_de_xp(xp), "verificado": True}

# --- ID token do Firebase: validacao com chaves publicas do Google ---
_CERTS_URL = ("https://www.googleapis.com/robot/v1/metadata/x509/"
              "securetoken@system.gserviceaccount.com")
_certs_cache = {"certs": {}, "expira": 0}
_certs_lock = threading.Lock()

def _b64url(dados):
    return base64.urlsafe_b64decode(dados + "=" * (-len(dados) % 4))

def _certs_google():
    agora = time.time()
    with _certs_lock:
        if _certs_cache["certs"] and agora < _certs_cache["expira"]:
            return _certs_cache["certs"]
    with urllib.request.urlopen(_CERTS_URL, timeout=10) as resp:
        certs = json.loads(resp.read())
        controle = resp.headers.get("Cache-Control", "")
    m = re.search(r"max-age=(\d+)", controle)
    with _certs_lock:
        _certs_cache.update(certs=certs,
                            expira=agora + (int(m.group(1)) if m else 3600))
    return certs

def claims_validos(claims, agora, projeto=PROJETO_FIREBASE):
    return (claims.get("aud") == projeto
            and claims.get("iss") == f"https://securetoken.google.com/{projeto}"
            and isinstance(claims.get("sub"), str) and claims["sub"] != ""
            and int(claims.get("exp", 0)) > agora
            and int(claims.get("iat", 0)) <= agora + 300)

def _url_foto_google_valida(url):
    """Foto Google so de host googleusercontent via HTTPS. A URL
    aceita pelo servidor vem da claim assinada `picture` do ID
    token (nunca de campo livre do cliente); esta checagem e a
    segunda trava contra URL estranha gravada/exibida."""
    if not isinstance(url, str) or not url or len(url) > 600:
        return False
    try:
        partes = urlsplit(url)
    except ValueError:
        return False
    host = (partes.hostname or "").lower()
    return (partes.scheme == "https"
            and (host == "googleusercontent.com"
                 or host.endswith(".googleusercontent.com"))
            and not partes.username and not partes.password
            and partes.port in (None, 443))

def validar_identidade(token):
    """{"uid", "provedor", "foto_google"} se o ID token Firebase
    for autentico e
    vigente, senao None. provedor = claim firebase.sign_in_provider
    ("google.com" conta Google, "anonymous" convidado) — e ele que
    barra convidado da ranqueada, nao palavra do cliente. Nao
    precisa de segredo: assinatura RS256 contra o certificado
    publico do Google indicado pelo kid."""
    try:
        cab, corpo, assinatura = str(token).split(".")
        header = json.loads(_b64url(cab))
        claims = json.loads(_b64url(corpo))
        if header.get("alg") != "RS256" or not claims_validos(claims, time.time()):
            return None
        pem = _certs_google().get(header.get("kid", ""))
        if not pem:
            return None
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        chave = x509.load_pem_x509_certificate(pem.encode()).public_key()
        chave.verify(_b64url(assinatura), f"{cab}.{corpo}".encode(),
                     padding.PKCS1v15(), hashes.SHA256())
        provedor = str((claims.get("firebase") or {}).get(
            "sign_in_provider", ""))
        foto = claims.get("picture") or ""
        if provedor != "google.com" \
                or not _url_foto_google_valida(foto):
            foto = ""
        return {"uid": claims["sub"], "provedor": provedor,
                "foto_google": foto}
    except Exception:
        return None

def validar_id_token(token):
    identidade = validar_identidade(token)
    return identidade["uid"] if identidade else None

def _agendar_sincronizacao_foto(uid, provedor, foto_google):
    """Agenda (sem travar a conexao) a gravacao da claim picture
    em fotos_perfil/{uid}. Chamado em TODO caminho que valida um
    token Google: autenticar/presenca, criar/entrar, filas,
    sistema, recompensa e compra. Antes so autenticar/estado/
    preload/foto_equipar sincronizavam: quem entrava direto pra
    sala/fila nunca gravava a foto e o amigo via o padrao offline.
    Dedupe por (uid,url) ja confirmada/em voo."""
    if not uid or provedor != "google.com" \
            or not _url_foto_google_valida(foto_google):
        return False
    chave = (uid, foto_google)
    with _cache_lock:
        if _foto_sync_confirmadas.get(uid) == foto_google \
                or chave in _foto_sync_pendentes:
            return False
        _foto_sync_pendentes.add(chave)
    async def tarefa():
        try:
            if await asyncio.to_thread(verificar_banimento, uid):
                return
            await asyncio.to_thread(
                _sincronizar_foto_google_uid, uid, provedor,
                foto_google)
        finally:
            with _cache_lock:
                _foto_sync_pendentes.discard(chave)
    try:
        asyncio.create_task(tarefa())
    except RuntimeError:
        with _cache_lock:
            _foto_sync_pendentes.discard(chave)
        return False
    return True

def _registrar_identidade(estado, identidade, agendar_foto=True):
    """Grava provedor/foto da claim na conexao e agenda o sync da
    foto Google (preservando escolha skin/custom/padrao)."""
    if not identidade:
        return None
    estado["provedor"] = identidade.get("provedor", "")
    estado["foto_google"] = identidade.get("foto_google", "")
    if agendar_foto:
        _agendar_sincronizacao_foto(
            identidade["uid"], estado["provedor"],
            estado["foto_google"])
    return identidade["uid"]

# --- Firestore via REST com service account (so servidor escreve) ---
# Sem service account nao ha como escrever com seguranca: usar o
# token do jogador exigiria regra permitindo ele escrever o proprio
# saldo (= cheat por REST). Nesse caso creditar() valida/calcula e
# devolve backend_nao_configurado, com tetos e idempotencia
# best-effort em memoria; o cliente cai no saldo local
# nao-verificado. Passo do dono em ECONOMIA.md.
# Ordem da credencial: 1) variavel FIREBASE_SERVICE_ACCOUNT_JSON,
# se existir; 2) Secret File do Render em
# /etc/secrets/firebase-service-account.json (o caminho que o dono
# usa: nao cola JSON em variavel pelo navegador). Nunca no repo/chat.
_sa_cache = {"token": "", "expira": 0}
_sa_lock = threading.Lock()
_sa_doc_cache = {"chave": None, "dados": None}
_memoria = {"tx": set(), "carteiras": {}}
_memoria_lock = threading.Lock()
_FS_BASE = (f"https://firestore.googleapis.com/v1/projects/"
            f"{PROJETO_FIREBASE}/databases/(default)/documents")
_FS_CAMINHO = (f"/v1/projects/{PROJETO_FIREBASE}"
               f"/databases/(default)/documents")
_CAMINHO_SERVICE_ACCOUNT_SECRET = Path(
    "/etc/secrets/firebase-service-account.json")

# --- Caches em memoria (TTL + invalidacao por escrita) ---
# O Firestore fica em southamerica-east1 e o Render em Oregon:
# cada chamada e um round trip longo, entao leitura repetida de
# dado que so o servidor escreve sai da memoria. Toda escrita do
# servidor passa por _invalidar_caches(writes) no commit, o que
# derruba a entrada afetada na hora; o TTL so limita o estrago de
# escrita externa (registro de nick/perfil pelo cliente) e de
# processo reiniciado. Banimento TTL curto de proposito.
CACHE_BAN_TTL = 25.0
CACHE_NICK_TTL = 300.0
CACHE_PERFIL_REG_TTL = 180.0
CACHE_PERFIL_PUB_TTL = 60.0
CACHE_FOTO_TTL = 60.0
CACHE_PINTURA_TTL = 60.0
CACHE_AMIGOS_TTL = 30.0
CACHE_CORREIO_TTL = 30.0
CACHE_HEARTBEAT_TTL = 600.0
CACHE_CONTA_GARANTIDA_TTL = 3600.0
_cache_lock = threading.Lock()
_cache_ban = {}            # uid -> (expira, doc|None)
_cache_nick = {}           # nick minusculo -> (expira, (uid,nome,genero))
_cache_perfil_reg = {}     # uid -> (expira, campos de perfis/{uid})
_cache_perfil_pub = {}     # uid -> (expira, {xp,pontos,skins,foto})
_cache_foto = {}           # uid -> (expira, doc fotos_perfil)
_cache_pintura = {}        # uid -> (expira, doc pinturas)
_foto_sync_confirmadas = {}  # uid -> foto_google ja gravada
_foto_sync_pendentes = set()  # (uid, foto_google) em voo
_cache_amigos = {}         # uid -> (expira, (amigos, pedidos) crus)
_cache_correio = {}        # uid -> (expira, (itens, nao_lidos))
_cache_heartbeat = {}      # uid -> {dia,tempo,em,em_partida,exp}
_cache_conta_garantida = {}  # uid -> expira
_CACHE_MISS = object()

def _cache_pegar(cache, chave):
    """Valor cacheado (copia) ou _CACHE_MISS se ausente/expirado."""
    agora = time.monotonic()
    with _cache_lock:
        entrada = cache.get(chave)
        if entrada is None:
            return _CACHE_MISS
        if entrada[0] <= agora:
            cache.pop(chave, None)
            return _CACHE_MISS
        return copy.deepcopy(entrada[1])

def _cache_guardar(cache, chave, valor, ttl):
    with _cache_lock:
        # Teto simples: cache nao vira vazamento de memoria.
        if len(cache) > 20000:
            cache.clear()
        cache[chave] = (time.monotonic() + ttl,
                        copy.deepcopy(valor))

def _cache_apagar(cache, *chaves):
    with _cache_lock:
        for chave in chaves:
            cache.pop(chave, None)

def _invalidar_caches(writes):
    """Derruba entradas de cache dos documentos escritos/apagados
    num commit (writes no formato REST). Chamado em TODO commit
    bem-sucedido do servidor: e o que mantem ban/nick/perfil/
    amigos/correio coerentes sem esperar o TTL."""
    for w in writes or []:
        nome = w.get("delete") or (w.get("update") or {}).get(
            "name", "")
        caminho = nome.split("/documents/", 1)[-1]
        seg = caminho.split("/")
        if len(seg) < 2:
            continue
        colecao, chave = seg[0], seg[1]
        if colecao == "banimentos":
            _cache_apagar(_cache_ban, chave)
        elif colecao == "nomes":
            _cache_apagar(_cache_nick, chave)
        elif colecao == "perfis":
            _cache_apagar(_cache_perfil_reg, chave)
        elif colecao == "fotos_perfil":
            _cache_apagar(_cache_foto, chave)
            _cache_apagar(_cache_perfil_pub, chave)
            with _cache_lock:
                _foto_sync_confirmadas.pop(chave, None)
        elif colecao == "pinturas":
            _cache_apagar(_cache_pintura, chave)
            _cache_apagar(_cache_perfil_pub, chave)
        elif colecao in ("carteiras", "ranqueada", "inventarios"):
            _cache_apagar(_cache_perfil_pub, chave)
            if "delete" in w:
                _cache_apagar(_cache_conta_garantida, chave)
        elif colecao in ("amizades", "pedidos"):
            _cache_apagar(_cache_amigos, chave)
        elif colecao in ("correio", "correio_estado"):
            _cache_apagar(_cache_correio, chave)
        elif colecao == "correio_global":
            with _cache_lock:
                _cache_correio.clear()
        elif colecao == "progresso" and "delete" in w:
            with _cache_lock:
                _cache_heartbeat.pop(chave, None)

# Leituras independentes em paralelo (threads persistentes: a
# conexao HTTPS keep-alive e thread-local e sobrevive entre
# chamadas). Chamada aninhada de dentro do pool roda sequencial
# pra nunca travar o pool esperando ele mesmo.
_pool_fs = ThreadPoolExecutor(max_workers=12,
                              thread_name_prefix="fs-paralelo")

def _paralelo(funcoes):
    """Executa callables sem argumento em paralelo e devolve os
    resultados na ordem. Erro da primeira que falhar propaga."""
    funcoes = list(funcoes)
    if len(funcoes) <= 1 or threading.current_thread().name \
            .startswith("fs-paralelo"):
        return [f() for f in funcoes]
    futuros = [_pool_fs.submit(f) for f in funcoes]
    return [f.result() for f in futuros]

def _service_account():
    """Service account parseada, cacheada: reler arquivo+JSON a
    cada chamada era custo puro. A chave do cache e o hash da
    variavel ou (mtime,tamanho) do Secret File, entao trocar a
    credencial no Render entra sem reiniciar o processo."""
    bruto_env = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "")
    if bruto_env:
        chave = ("env", hashlib.sha256(
            bruto_env.encode()).hexdigest())
        bruto = bruto_env
    else:
        try:
            st = _CAMINHO_SERVICE_ACCOUNT_SECRET.stat()
        except OSError:
            with _cache_lock:
                _sa_doc_cache.update(chave=None, dados=None)
            return None
        chave = ("arq", st.st_mtime_ns, st.st_size)
        bruto = None
    with _cache_lock:
        if _sa_doc_cache["chave"] == chave:
            return _sa_doc_cache["dados"]
    if bruto is None:
        try:
            bruto = _CAMINHO_SERVICE_ACCOUNT_SECRET.read_text(
                encoding="utf-8")
        except OSError:
            return None
    try:
        dados = json.loads(bruto)
    except ValueError:
        dados = None
    if not isinstance(dados, dict) or not dados.get("client_email") \
            or not dados.get("private_key"):
        dados = None
    with _cache_lock:
        _sa_doc_cache.update(chave=chave, dados=dados)
    return dados

# --- HTTPS com keep-alive (thread-local) ---
# Antes cada _fs era um urllib novo: TCP+TLS handshake inteiro
# por chamada (Oregon -> Firestore). Agora a conexao vive na
# thread e e reusada; se o servidor fechou a ociosa, a primeira
# falha numa conexao reusada reconecta e repete uma vez.
_http_local = threading.local()
_HTTP_TIMEOUT = 10  # s; era 15 no urllib, round trip normal << isso

def _conexao_https(host):
    conns = getattr(_http_local, "conns", None)
    if conns is None:
        conns = _http_local.conns = {}
    conn = conns.get(host)
    if conn is not None:
        return conn, True
    conn = http.client.HTTPSConnection(host, timeout=_HTTP_TIMEOUT)
    conns[host] = conn
    return conn, False

def _fechar_https(host):
    conns = getattr(_http_local, "conns", None) or {}
    conn = conns.pop(host, None)
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass

def _https_json(host, metodo, caminho, corpo_bytes, cabecalhos):
    """(status, json) reusando a conexao da thread. Erro HTTP
    vira status (como antes); erro de rede numa conexao reusada
    (fechada por ociosidade) reconecta e tenta de novo uma vez;
    em conexao nova propaga."""
    for tentativa in range(2):
        conn, reusada = _conexao_https(host)
        try:
            conn.request(metodo, caminho, body=corpo_bytes,
                         headers=cabecalhos)
            resp = conn.getresponse()
            bruto = resp.read()
            status = resp.status
            if resp.will_close:
                _fechar_https(host)
        except (http.client.HTTPException, OSError):
            _fechar_https(host)
            if reusada and tentativa == 0:
                continue
            raise
        try:
            return status, json.loads(bruto or b"{}")
        except ValueError:
            return status, {}

def _token_acesso(sa):
    agora = int(time.time())
    if _sa_cache["token"] and agora < _sa_cache["expira"] - 60:
        return _sa_cache["token"]
    with _sa_lock:  # uma thread renova, as outras esperam o token
        agora = int(time.time())
        if _sa_cache["token"] and agora < _sa_cache["expira"] - 60:
            return _sa_cache["token"]
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
        def seg(obj):
            return base64.urlsafe_b64encode(
                json.dumps(obj, separators=(",", ":")).encode()).rstrip(b"=").decode()
        cab = seg({"alg": "RS256", "typ": "JWT"})
        corpo = seg({"iss": sa["client_email"], "sub": sa["client_email"],
                     "aud": "https://oauth2.googleapis.com/token",
                     "scope": "https://www.googleapis.com/auth/datastore",
                     "iat": agora, "exp": agora + 3600})
        chave = serialization.load_pem_private_key(sa["private_key"].encode(), None)
        assinatura = chave.sign(f"{cab}.{corpo}".encode(),
                                padding.PKCS1v15(), hashes.SHA256())
        jwt = f"{cab}.{corpo}." + base64.urlsafe_b64encode(assinatura).rstrip(b"=").decode()
        status, dados = _https_json(
            "oauth2.googleapis.com", "POST", "/token",
            urllib.parse.urlencode({
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": jwt}).encode(),
            {"Content-Type": "application/x-www-form-urlencoded"})
        if status != 200 or not dados.get("access_token"):
            raise RuntimeError(f"token oauth {status}")
        _sa_cache.update(token=dados["access_token"],
                         expira=agora + int(dados.get("expires_in", 3600)))
        return _sa_cache["token"]

def _fs(sa, metodo, caminho, corpo=None):
    """Uma chamada REST ao Firestore: (status, json). Mesma
    assinatura/retorno de sempre (testes substituem esta funcao);
    por dentro reusa conexao HTTPS keep-alive da thread e, num
    401 (token vencido/revogado), renova o token e repete uma vez."""
    corpo_bytes = json.dumps(corpo).encode() \
        if corpo is not None else None
    for tentativa in range(2):
        status, dados = _https_json(
            "firestore.googleapis.com", metodo, _FS_CAMINHO + caminho,
            corpo_bytes,
            {"Authorization": f"Bearer {_token_acesso(sa)}",
             "Content-Type": "application/json"})
        if status == 401 and tentativa == 0:
            with _sa_lock:
                _sa_cache.update(token="", expira=0)
            continue
        return status, dados

def _valor_campo(v):
    # Python -> valor Firestore REST (bool antes de int: bool e int).
    if isinstance(v, bool):
        return {"booleanValue": v}
    if isinstance(v, int):
        return {"integerValue": str(v)}
    if isinstance(v, float):
        return {"doubleValue": v}
    if isinstance(v, dict):
        return {"mapValue": {"fields": _campos(v)}}
    if isinstance(v, (list, tuple)):
        return {"arrayValue": {"values": [_valor_campo(x) for x in v]}}
    if v is None:
        return {"nullValue": None}
    return {"stringValue": str(v)}

def _campos(dados):
    return {k: _valor_campo(v) for k, v in dados.items()}

def _ler_valor(v):
    if "integerValue" in v:
        return int(v["integerValue"])
    if "doubleValue" in v:
        return float(v["doubleValue"])
    if "booleanValue" in v:
        return bool(v["booleanValue"])
    if "stringValue" in v:
        return v["stringValue"]
    if "timestampValue" in v:
        return v["timestampValue"]
    if "mapValue" in v:
        return _ler_campos(v["mapValue"])
    if "arrayValue" in v:
        return [_ler_valor(x) for x in v["arrayValue"].get("values", [])]
    return None

def _ler_campos(doc):
    return {k: _ler_valor(v)
            for k, v in (doc or {}).get("fields", {}).items()}

def _creditar_firestore(sa, uid, partida_id, origem, resultado, dificuldade, agora):
    tx_id = id_transacao(uid, partida_id)
    nome_carteira = (f"projects/{PROJETO_FIREBASE}/databases/(default)"
                     f"/documents/carteiras/{uid}")
    nome_tx = (f"projects/{PROJETO_FIREBASE}/databases/(default)"
               f"/documents/transacoes/{tx_id}")
    for _tentativa in range(3):  # conflito de transacao: reler e tentar
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        # batchGet (carteira+tx+ranqueada numa chamada) em paralelo
        # com a listagem do inventario: 2 round trips de leitura.
        docs, (_s_i, dados_i) = _paralelo([
            lambda: _ler_varios_bruto(sa, [
                f"carteiras/{uid}", f"transacoes/{tx_id}",
                f"ranqueada/{uid}"], tx),
            lambda: _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")])
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        bruto_c = docs[f"carteiras/{uid}"]
        carteira = _ler_campos({"fields": bruto_c}) \
            if bruto_c is not None else None
        motivo, nova, gratis, xp = decidir_credito(
            carteira, docs[f"transacoes/{tx_id}"] is not None,
            origem, resultado, dificuldade, agora)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"creditado": False, "motivo": motivo,
                    "gratis_delta": 0, "xp_delta": 0,
                    "carteira": carteira_publica(carteira)}
        nova = dict(nova, versao=1, atualizado_em=datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        campos = _campos({k: v for k, v in nova.items()
                          if k != "atualizado_em"})
        campos["atualizado_em"] = {"timestampValue": nova["atualizado_em"]}
        transacao = {"uid": uid, "tipo": "recompensa_partida",
                     "origem": origem, "partida_id": partida_id,
                     "resultado": resultado, "gratis_delta": gratis,
                     "paga_delta": 0, "xp_delta": xp}
        campos_tx = _campos(transacao)
        campos_tx["criado_em"] = {"timestampValue": nova["atualizado_em"]}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        snapshot = _write_snapshot_ranqueada(
            uid, docs[f"ranqueada/{uid}"], nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            _invalidar_caches(writes)
            return {"creditado": True, "motivo": "", "gratis_delta": gratis,
                    "xp_delta": xp, "carteira": carteira_publica(nova)}
        # 409 = transacao abortada ou tx ja existia (corrida): reler
        # decide ja_creditado na proxima volta.
    return {"creditado": False, "motivo": "conflito", "gratis_delta": 0,
            "xp_delta": 0, "carteira": None}

def _writes_padrao(uid, existentes, agora):
    """Writes (create-only) das skins padrao que faltam no inventario.
    Toda conta comeca com as 6 equipadas; se outra skin da peca ja
    estiver equipada, a padrao entra desequipada. existentes = lista
    de dicts do inventario atual."""
    tem = {d.get("skin_id") for d in existentes}
    equipada_peca = {d.get("peca") for d in existentes if d.get("equipada")}
    carimbo = datetime.fromtimestamp(
        agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    writes = []
    for peca in PECAS:
        skin_id = f"padrao_{peca}"
        if skin_id in tem:
            continue
        campos = _campos({"skin_id": skin_id, "raridade": "comum",
                          "peca": peca, "pack": "padrao",
                          "equipada": peca not in equipada_peca})
        campos["obtida_em"] = {"timestampValue": carimbo}
        writes.append({
            "update": {"name": (f"projects/{PROJETO_FIREBASE}/databases/"
                                f"(default)/documents/inventarios/{uid}"
                                f"/skins/{skin_id}"), "fields": campos},
            "currentDocument": {"exists": False}})
    return writes

def garantir_conta(uid):
    """Cria carteira zerada + pack padrao equipado se faltarem
    (idempotente, create-only). Chamado ao autenticar; sem service
    account nao faz nada (cliente garante o padrao na leitura).
    Conta ja garantida neste processo nao relê o Firestore a cada
    reconexao (cache; delecao da conta derruba a entrada)."""
    sa = _service_account()
    if sa is None or not uid:
        return False
    with _cache_lock:
        if _cache_conta_garantida.get(uid, 0) > time.monotonic():
            return True
    agora = time.time()
    try:
        for _ in range(2):
            docs, (_s_i, dados_i) = _paralelo([
                lambda: _ler_varios_bruto(sa, [f"carteiras/{uid}"]),
                lambda: _fs(sa, "GET",
                            f"/inventarios/{uid}/skins")])
            existentes = [_ler_campos(d)
                          for d in dados_i.get("documents", [])]
            writes = _writes_padrao(uid, existentes, agora)
            if docs[f"carteiras/{uid}"] is None:
                carimbo = datetime.fromtimestamp(
                    agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                campos = _campos({"gratis": 0, "paga": 0, "xp": 0,
                                  "dia": _dia_utc(agora), "bot_hoje": 0,
                                  "online_hoje": 0, "ultimo_bot_em": 0,
                                  "versao": 1})
                campos["atualizado_em"] = {"timestampValue": carimbo}
                writes.append({
                    "update": {"name": (f"projects/{PROJETO_FIREBASE}"
                                        f"/databases/(default)/documents"
                                        f"/carteiras/{uid}"),
                               "fields": campos},
                    "currentDocument": {"exists": False}})
            if not writes:
                with _cache_lock:
                    _cache_conta_garantida[uid] = \
                        time.monotonic() + CACHE_CONTA_GARANTIDA_TTL
                return True
            status, _ = _fs(sa, "POST", ":commit", {"writes": writes})
            if status == 200:
                _invalidar_caches(writes)
                with _cache_lock:
                    _cache_conta_garantida[uid] = \
                        time.monotonic() + CACHE_CONTA_GARANTIDA_TTL
                return True
        return False
    except Exception as e:
        print("garantir_conta falhou:", type(e).__name__, e)
        return False

def creditar(uid, partida_id, origem, resultado, dificuldade="medio"):
    """Credita a recompensa (sincrono; chamar via asyncio.to_thread).
    Devolve {creditado, motivo, gratis_delta, xp_delta, carteira}."""
    agora = time.time()
    sa = _service_account()
    if sa is None:
        with _memoria_lock:
            tx_id = id_transacao(uid, partida_id)
            motivo, nova, gratis, xp = decidir_credito(
                _memoria["carteiras"].get(uid), tx_id in _memoria["tx"],
                origem, resultado, dificuldade, agora)
            if motivo:
                return {"creditado": False, "motivo": motivo,
                        "gratis_delta": 0, "xp_delta": 0, "carteira": None}
            _memoria["tx"].add(tx_id)
            _memoria["carteiras"][uid] = nova
            # Nao creditou de verdade: deltas vao pro saldo local
            # nao-verificado do cliente, tetos valem em memoria.
            return {"creditado": False, "motivo": "backend_nao_configurado",
                    "gratis_delta": gratis, "xp_delta": xp, "carteira": None}
    try:
        return _creditar_firestore(sa, uid, partida_id, origem,
                                   resultado, dificuldade, agora)
    except Exception as e:  # rede/credencial: jogo nunca trava por isso
        print("creditar falhou:", type(e).__name__, e)
        gratis, xp = calcular_recompensa(origem, resultado, dificuldade)
        return {"creditado": False, "motivo": "backend_indisponivel",
                "gratis_delta": gratis, "xp_delta": xp, "carteira": None}

def _comprar_firestore(sa, uid, skin_id, skin, agora, moeda=""):
    tx_id = id_transacao_compra(uid, skin_id)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    nome_carteira = f"{base}/carteiras/{uid}"
    nome_skin = f"{base}/inventarios/{uid}/skins/{skin_id}"
    nome_tx = f"{base}/transacoes/{tx_id}"
    for _tentativa in range(3):  # conflito: reler e tentar de novo
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        docs, (_s_i, dados_i) = _paralelo([
            lambda: _ler_varios_bruto(sa, [
                f"carteiras/{uid}",
                f"inventarios/{uid}/skins/{skin_id}",
                f"transacoes/{tx_id}", f"ranqueada/{uid}"], tx),
            lambda: _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")])
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        bruto_c = docs[f"carteiras/{uid}"]
        carteira = _ler_campos({"fields": bruto_c}) \
            if bruto_c is not None else None
        # tx de compra ja existe = ja comprou (mesmo se o doc da
        # skin sumisse): idempotente, nao cobra de novo.
        motivo, nova, usar_gratis, usar_paga = decidir_compra(
            carteira,
            docs[f"inventarios/{uid}/skins/{skin_id}"] is not None
            or docs[f"transacoes/{tx_id}"] is not None, skin, moeda)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"ok": False, "motivo": motivo, "gratis_delta": 0,
                    "paga_delta": 0,
                    "carteira": carteira_publica(carteira)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        nova = dict(nova, versao=1)
        if not nova.get("dia"):
            nova["dia"] = _dia_utc(agora)
        campos = _campos(nova)
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_skin = _campos({"skin_id": skin_id,
                               "raridade": skin["raridade"],
                               "peca": skin["peca"], "pack": skin["pack"],
                               "equipada": False})
        campos_skin["obtida_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "compra_skin",
                             "origem": "loja", "skin_id": skin_id,
                             "gratis_delta": -usar_gratis,
                             "paga_delta": -usar_paga,
                             "xp_delta": int(skin["preco_gratis"]) // 10})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_skin, "fields": campos_skin},
             "currentDocument": {"exists": False}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        snapshot = _write_snapshot_ranqueada(
            uid, docs[f"ranqueada/{uid}"], nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            _invalidar_caches(writes)
            return {"ok": True, "motivo": "",
                    "gratis_delta": -usar_gratis,
                    "paga_delta": -usar_paga,
                    "carteira": carteira_publica(nova)}
        # 409 = corrida (outra compra/credito no meio): reler decide
        # ja_possui/saldo na proxima volta.
    return {"ok": False, "motivo": "conflito", "gratis_delta": 0,
            "paga_delta": 0, "carteira": None}

def comprar(uid, skin_id, moeda=""):
    """Compra de skin (sincrono; chamar via asyncio.to_thread).
    Devolve {ok, motivo, gratis_delta, paga_delta, carteira}.
    Sem service account: backend_nao_configurado, sem cobrar e sem
    conceder (diferente da recompensa, compra nao tem saldo local:
    saldo nao-verificado nao vale na loja)."""
    if skin_id in {f"padrao_{peca}" for peca in PECAS}:
        return {"ok": False, "motivo": "ja_possui",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    skin = _itens_catalogo_loja().get(skin_id)
    if skin is None:
        return {"ok": False, "motivo": "skin_desconhecida",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    sa = _service_account()
    if sa is None:
        return {"ok": False, "motivo": "backend_nao_configurado",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    try:
        return _comprar_firestore(sa, uid, skin_id, skin, time.time(), moeda)
    except Exception as e:  # rede/credencial: nada foi cobrado
        print("comprar falhou:", type(e).__name__, e)
        return {"ok": False, "motivo": "backend_indisponivel",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}

# --- Migracao de conta local (convidado so neste aparelho) ---
# O saldo local e relato do cliente (arquivo editavel): teto duro
# compativel com o que o bot rende de verdade (max ~200 gratis e
# ~250 xp/dia no teto de 10 partidas) por alguns dias de jogo, e
# paga NUNCA migra (moeda paga local nunca foi comprada de verdade).
# Uma vez so por uid e so pra carteira nova/zerada: quem ja tem
# saldo verificado nao soma relato local por cima.
MIGRACAO_GRATIS_TETO = 1000
MIGRACAO_XP_TETO = 2000

def id_transacao_migracao(uid):
    return hashlib.sha256(f"{uid}:migracao_local".encode()).hexdigest()[:40]

def decidir_migracao(carteira, tx_existe, gratis_local, xp_local, agora):
    """Puro/testavel: (motivo_recusa|None, nova_carteira, gratis, xp).
    carteira = dict atual ou None. Valores locais fora da faixa sao
    cortados no teto (nunca recusam a migracao inteira por isso)."""
    if tx_existe:
        return "ja_migrado", carteira, 0, 0
    if carteira and (int(carteira.get("gratis", 0)) > 0
                     or int(carteira.get("paga", 0)) > 0
                     or int(carteira.get("xp", 0)) > 0):
        return "carteira_existente", carteira, 0, 0
    gratis = max(0, min(MIGRACAO_GRATIS_TETO, int(gratis_local)))
    xp = max(0, min(MIGRACAO_XP_TETO, int(xp_local)))
    nova = {"gratis": gratis, "paga": 0, "xp": xp,
            "dia": _dia_utc(agora), "bot_hoje": 0,
            "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:  # zerada mas existe (garantir_conta): preserva dia/tetos
        for k in ("dia", "bot_hoje", "online_hoje", "ultimo_bot_em"):
            if k in carteira:
                nova[k] = carteira[k]
    return None, nova, gratis, xp

def _migrar_firestore(sa, uid, gratis_local, xp_local, agora):
    tx_id = id_transacao_migracao(uid)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    nome_carteira = f"{base}/carteiras/{uid}"
    nome_tx = f"{base}/transacoes/{tx_id}"
    for _tentativa in range(3):
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "?transaction=" + urllib.parse.quote(tx)
        docs, (_s_i, dados_i) = _paralelo([
            lambda: _ler_varios_bruto(sa, [
                f"carteiras/{uid}", f"transacoes/{tx_id}"], tx),
            lambda: _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")])
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        bruto_c = docs[f"carteiras/{uid}"]
        carteira = _ler_campos({"fields": bruto_c}) \
            if bruto_c is not None else None
        motivo, nova, gratis, xp = decidir_migracao(
            carteira, docs[f"transacoes/{tx_id}"] is not None,
            gratis_local, xp_local, agora)
        if motivo:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"ok": motivo == "ja_migrado", "motivo": motivo,
                    "gratis_delta": 0, "xp_delta": 0,
                    "carteira": carteira_publica(carteira)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        campos = _campos(dict(nova, versao=1))
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "migracao_local",
                             "origem": "conta_local", "partida_id": "",
                             "gratis_delta": gratis, "paga_delta": 0,
                             "xp_delta": xp})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            _invalidar_caches(writes)
            return {"ok": True, "motivo": "", "gratis_delta": gratis,
                    "xp_delta": xp, "carteira": carteira_publica(nova)}
    return {"ok": False, "motivo": "conflito", "gratis_delta": 0,
            "xp_delta": 0, "carteira": None}

def migrar_local(uid, gratis_local, xp_local):
    """Migra o saldo local pra carteira verificada (sincrono; chamar
    via asyncio.to_thread). Sem service account: nada migra e o
    cliente mantem o pendente pra tentar de novo."""
    sa = _service_account()
    if sa is None:
        return {"ok": False, "motivo": "backend_nao_configurado",
                "gratis_delta": 0, "xp_delta": 0, "carteira": None}
    try:
        return _migrar_firestore(sa, uid, gratis_local, xp_local,
                                 time.time())
    except Exception as e:
        print("migrar_local falhou:", type(e).__name__, e)
        return {"ok": False, "motivo": "backend_indisponivel",
                "gratis_delta": 0, "xp_delta": 0, "carteira": None}

# ================= Ranqueada: patentes, pontos, fila =================
# So conta Google (provedor do ID token). Servidor autoritativo:
# valida cada lance (sala comum), deriva as capturas do proprio
# tabuleiro, calcula os pontos e credita em ranqueada/{uid} +
# transacoes/{tx} create-only idempotente por partida — cliente
# nunca escreve ponto/patente (regras: leitura autenticada pra
# leaderboard, escrita so servidor). Calibracao por simulacao
# bot-vs-bot em verificacao-ranqueada/ (script + resultados);
# numeros e tabelas em ECONOMIA.md, secao Ranqueada.
#
# Pontos da partida (detalhamento vai pro cliente):
#   valores: peao 1, cavalo/bispo 3, torre 5, dama 9 (rei nao conta)
#   base = clamp(4*valor_capturado - 3*valor_perdido, 10, 110)
#     (saldo de capturas: capturar soma, perder subtrai um pouco
#     menos; piso 10 = participacao minima, teto 110 anti-farm de
#     partida longa de trocas)
#   bonus de captura dificil = 3 * max(0, valor_capturada -
#     valor_capturante) por captura, teto 36/partida
#     (peao come dama +24, cavalo come dama +18, peao come torre
#     +12, peao come cavalo +6, troca igual 0, dama come peao 0)
#   vitoria: base + bonus + 50% da base (ajuste = base//2)
#   empate:  base + bonus + 10 (pequena quantia pros dois)
#   derrota: perde o bonus e metade da base -> total = base//2
#   Piso coerente: total da partida >= 5 sempre e pontos totais
#   NUNCA diminuem (patente nunca regride); derrota rende pouco,
#   nao pune o acumulado. Depois de Imperador 3 continua somando.
VALOR_PECA_RANQUEADA = {"peao": 1, "cavalo": 3, "bispo": 3,
                        "torre": 5, "dama": 9, "rei": 0}
BASE_RANQUEADA_PISO = 10
BASE_RANQUEADA_TETO = 110
BONUS_CAPTURA_POR_VALOR = 3
BONUS_RANQUEADA_TETO = 36
BONUS_EMPATE_RANQUEADA = 10
RANQUEADA_TETO_PAR_DIA = 6  # partidas creditadas/dia contra o mesmo
                            # oponente (memoria do servidor; anti-farm
                            # de contas combinadas, reseta no restart)

# Escada de nobreza: 16 patentes x 3 estrelas = 48 niveis
# (indice 0 = Escravo 1 ... 47 = Imperador/Imperatriz 3). Mesma
# lista/nomes da UI (scripts/ranqueada_ui.gd, emblemas por
# patente_idx 0-15); nome pelo genero da conta.
PATENTES = [("Escravo", "Escravo"), ("Plebeu", "Plebeu"),
            ("Servo", "Servo"), ("Artesão", "Artesão"),
            ("Comerciante", "Comerciante"),
            ("Escudeiro", "Escudeiro"), ("Cavaleiro", "Cavaleiro"),
            ("Barão", "Baronesa"), ("Visconde", "Vicondessa"),
            ("Conde", "Condessa"), ("Marquês", "Marquesa"),
            ("Duque", "Duquesa"), ("Arquiduque", "Arquiduquesa"),
            ("Príncipe", "Princesa"), ("Rei", "Rainha"),
            ("Imperador", "Imperatriz")]
PATENTE_INDICE_MAXIMO = len(PATENTES) * 3 - 1  # 47

def requisito_patente(indice):
    """Pontos pra subir DO nivel `indice` pro proximo.
    Escravo (indices 0,1,2): 500 cada (Escravo1->2 = 500,
    Escravo3 = 1000 acumulados, Plebeu1 = 1500). De Plebeu em
    diante: 500 x multiplicador, multiplicador comeca 1,5x no
    Plebeu1 e sobe +0,1x por nivel, sem teto (750, 800, 850...;
    Imperador2->3 = 2900; total ate Imperador3 = 81.800 pontos)."""
    indice = max(0, int(indice))
    if indice < 3:
        return 500
    return 750 + 50 * (indice - 3)

def limiar_patente(indice):
    """Pontos acumulados minimos pra ESTAR no nivel `indice`."""
    indice = max(0, min(PATENTE_INDICE_MAXIMO, int(indice)))
    return sum(requisito_patente(i) for i in range(indice))

def patente_de_pontos(pontos, genero="M"):
    """Patente derivada dos pontos acumulados (nunca gravada como
    verdade separada: patente_indice no Firestore e so indice pra
    consulta/leaderboard, recalculado a cada credito)."""
    pontos = max(0, int(pontos))
    indice = 0
    while indice < PATENTE_INDICE_MAXIMO \
            and limiar_patente(indice + 1) <= pontos:
        indice += 1
    nome = PATENTES[indice // 3][1 if genero == "F" else 0]
    estrela = indice % 3 + 1
    limiar = limiar_patente(indice)
    if indice >= PATENTE_INDICE_MAXIMO:
        requisito = None
        faltam = 0
    else:
        requisito = requisito_patente(indice)
        faltam = limiar + requisito - pontos
    return {"indice": indice, "patente_idx": indice // 3,
            "nome": nome, "estrela": estrela, "nivel": estrela,
            "rotulo": f"{nome} {estrela}", "pontos": pontos,
            "pontos_no_nivel": pontos - limiar,
            "pontos_nivel_atual": pontos - limiar,
            "requisito_proximo": requisito,
            "pontos_proximo_nivel": requisito if requisito else 0,
            "faltam": faltam}

def calcular_pontos_ranqueada(capturas, capturas_oponente, resultado):
    """Puro/testavel. capturas = [{capturada, capturante}, ...] do
    jogador; capturas_oponente idem do outro lado (valor perdido).
    resultado vitoria|empate|derrota. Devolve o detalhamento que
    vai pro cliente; base + bonus_aplicado + ajuste == total."""
    valor_capturado = sum(VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
                          for c in capturas)
    valor_perdido = sum(VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
                        for c in capturas_oponente)
    base = max(BASE_RANQUEADA_PISO, min(BASE_RANQUEADA_TETO,
               4 * valor_capturado - 3 * valor_perdido))
    bonus_lista = []
    for c in capturas:
        dif = (VALOR_PECA_RANQUEADA.get(c["capturada"], 0)
               - VALOR_PECA_RANQUEADA.get(c["capturante"], 0))
        if dif > 0:
            bonus_lista.append({"capturada": c["capturada"],
                                "capturante": c["capturante"],
                                "bonus": BONUS_CAPTURA_POR_VALOR * dif})
    bonus = min(BONUS_RANQUEADA_TETO,
                sum(b["bonus"] for b in bonus_lista))
    if resultado == "vitoria":
        ajuste = base // 2
        bonus_aplicado = bonus
    elif resultado == "empate":
        ajuste = BONUS_EMPATE_RANQUEADA
        bonus_aplicado = bonus
    else:  # derrota: perde o bonus e metade da base
        ajuste = -(base - base // 2)
        bonus_aplicado = 0
    return {"resultado": resultado,
            "valor_capturado": valor_capturado,
            "valor_perdido": valor_perdido,
            "saldo_capturas": valor_capturado - valor_perdido,
            "base": base, "bonus_capturas": bonus,
            "bonus": bonus_aplicado,
            "bonus_lista": bonus_lista,
            "bonus_aplicado": bonus_aplicado,
            "bonus_perdido": bonus - bonus_aplicado,
            "ajuste": ajuste, "ajuste_resultado": ajuste,
            "requisito_patente": None, "teto_patente": None,
            "ajuste_teto": 0,
            "total": base + bonus_aplicado + ajuste}

# Teto por partida: literalmente 30% do requisito do nivel de
# patente ATUAL (antes do credito), independente de quantos
# pontos ja tem dentro do nivel/faltam pro proximo. Escravo:
# requisito 500 -> teto 150, tenha 0 ou 499 pontos no nivel.
# Vale pra toda ranqueada (humano e bot disfarcado) e substitui
# o antigo teto fixo agressivo contra bot; o anti-farm diario
# contra bot e o teto por par continuam separados.
PATENTE_TETO_NUMERADOR = 30
PATENTE_TETO_DENOMINADOR = 100

def teto_patente(indice):
    """(requisito_patente, teto_patente) do nivel `indice`."""
    indice = max(0, min(PATENTE_INDICE_MAXIMO, int(indice)))
    requisito = requisito_patente(indice)
    return requisito, (requisito * PATENTE_TETO_NUMERADOR
                       // PATENTE_TETO_DENOMINADOR)

def aplicar_teto_patente(detalhe, indice_patente=None,
                         pontos_antes=None):
    """Copia do detalhe com total capado em 30% do requisito do
    nivel atual. Idempotente (reaplicar nao corta 2x) e mantem
    base + bonus + ajuste == total, com ajuste_teto <= 0 sendo a
    parte do ajuste que veio do teto. O nivel vem de
    pontos_antes quando dado (transacao, autoritativo), senao de
    indice_patente (perfil no pareamento, exibicao sem credito)."""
    detalhe = dict(detalhe)
    if pontos_antes is not None:
        indice = patente_de_pontos(pontos_antes)["indice"]
    elif indice_patente is not None:
        indice = int(indice_patente)
    else:
        indice = 0
    requisito, teto = teto_patente(indice)
    ajuste_teto_antigo = int(detalhe.get("ajuste_teto") or 0)
    total_original = int(detalhe["total"]) - ajuste_teto_antigo
    ajuste_original = int(detalhe["ajuste_resultado"]) \
        - ajuste_teto_antigo
    ajuste_teto = min(0, teto - total_original)
    detalhe["requisito_patente"] = requisito
    detalhe["teto_patente"] = teto
    detalhe["ajuste_teto"] = ajuste_teto
    detalhe["ajuste_resultado"] = ajuste_original + ajuste_teto
    detalhe["ajuste"] = detalhe["ajuste_resultado"]
    detalhe["bonus"] = detalhe["bonus_aplicado"]
    detalhe["total"] = total_original + ajuste_teto
    return detalhe

def id_transacao_ranqueada(uid, partida_id):
    return hashlib.sha256(
        f"{uid}:ranqueada:{partida_id}".encode()).hexdigest()[:40]

def decidir_ranqueada(doc, tx_existe, uid, perfil, resultado, total,
                      xp_conta):
    """Puro/testavel: (motivo_recusa|None, novo_doc|doc_atual).
    doc = ranqueada/{uid} atual ou None (primeira partida)."""
    if tx_existe:
        return "ja_creditado", doc
    novo = {"uid": uid, "nome": perfil["nome"],
            "genero": perfil["genero"], "pontos": 0,
            "patente_indice": 0, "nivel_conta": 0, "xp": 0,
            "vitorias": 0, "empates": 0, "derrotas": 0,
            "partidas": 0, "versao": 1}
    if doc:
        novo.update({k: doc[k] for k in novo if k in doc})
        # nome/genero autoritativos do perfil registrado vencem
        novo["nome"] = perfil["nome"]
        novo["genero"] = perfil["genero"]
    novo["pontos"] = int(novo["pontos"]) + int(total)
    novo["partidas"] = int(novo["partidas"]) + 1
    campo = {"vitoria": "vitorias", "empate": "empates"}.get(
        resultado, "derrotas")
    novo[campo] = int(novo[campo]) + 1
    novo["patente_indice"] = patente_de_pontos(
        novo["pontos"], novo["genero"])["indice"]
    novo["xp"] = int(xp_conta)
    novo["nivel_conta"] = nivel_de_xp(xp_conta)
    return None, novo

def _write_snapshot_ranqueada(uid, campos_brutos, xp_conta, agora):
    """Write que atualiza nivel_conta/xp de ranqueada/{uid} JA
    existente (leaderboard por level nao fica velho quando o XP
    sobe fora da ranqueada: bot, online comum, compra). None se o
    doc nao existe — quem nunca jogou ranqueada nao entra no rank."""
    if not campos_brutos:
        return None
    campos = dict(campos_brutos)
    campos["xp"] = {"integerValue": str(int(xp_conta))}
    campos["nivel_conta"] = {"integerValue": str(nivel_de_xp(xp_conta))}
    campos["atualizado_em"] = {"timestampValue": datetime.fromtimestamp(
        agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    return {"update": {"name": (f"projects/{PROJETO_FIREBASE}/databases/"
                                f"(default)/documents/ranqueada/{uid}"),
                       "fields": campos}}

def _creditar_ranqueada_firestore(sa, uid, partida_id, perfil_fila,
                                  resultado, total, agora,
                                  detalhe=None):
    tx_id = id_transacao_ranqueada(uid, partida_id)
    base = f"projects/{PROJETO_FIREBASE}/databases/(default)/documents"
    for _tentativa in range(3):
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        docs = _ler_varios_bruto(sa, [
            f"ranqueada/{uid}", f"transacoes/{tx_id}",
            f"perfis/{uid}", f"carteiras/{uid}"], tx)
        bruto_r = docs[f"ranqueada/{uid}"]
        doc = _ler_campos({"fields": bruto_r}) \
            if bruto_r is not None else None
        # Nome/genero do perfil registrado (autoritativo); a fila
        # so e reserva se o perfil ainda nao existir.
        perfil = perfil_fila
        bruto_p = docs[f"perfis/{uid}"]
        if bruto_p is not None:
            campos_perfil = _ler_campos({"fields": bruto_p})
            if campos_perfil.get("nome_exibicao"):
                perfil = {"nome": campos_perfil["nome_exibicao"],
                          "genero": campos_perfil.get("genero", "M")}
        bruto_c = docs[f"carteiras/{uid}"]
        xp_conta = int(_ler_campos({"fields": bruto_c}).get(
            "xp", 0)) if bruto_c is not None else 0
        pontos_antes = int(doc["pontos"]) if doc else 0
        # Teto calculado DENTRO da transacao, do nivel real antes
        # do credito (nao do perfil do pareamento, que pode ter
        # envelhecido durante a partida).
        detalhe_final = aplicar_teto_patente(
            detalhe, pontos_antes=pontos_antes) \
            if detalhe is not None else None
        total_final = detalhe_final["total"] \
            if detalhe_final is not None else int(total)
        motivo, novo = decidir_ranqueada(
            doc, docs[f"transacoes/{tx_id}"] is not None,
            uid, perfil, resultado, total_final, xp_conta)
        genero = perfil["genero"]
        if motivo:
            # Ja creditado: se a transacao original gravou o teto,
            # devolve o detalhe EXATO dela (nivel pode ter mudado).
            bruto_tx = docs[f"transacoes/{tx_id}"]
            if detalhe_final is not None and bruto_tx is not None:
                campos_tx_antiga = _ler_campos(
                    {"fields": bruto_tx})
                if "ajuste_teto" in campos_tx_antiga:
                    ajuste_teto = int(
                        campos_tx_antiga["ajuste_teto"])
                    detalhe_final = dict(detalhe)
                    detalhe_final.update(
                        requisito_patente=int(campos_tx_antiga.get(
                            "requisito_patente") or 0),
                        teto_patente=int(campos_tx_antiga.get(
                            "teto_patente") or 0),
                        ajuste_teto=ajuste_teto,
                        ajuste_resultado=int(
                            detalhe["ajuste_resultado"])
                            - int(detalhe.get("ajuste_teto") or 0)
                            + ajuste_teto,
                        total=int(campos_tx_antiga.get(
                            "pontos_delta") or 0))
                    detalhe_final["ajuste"] = \
                        detalhe_final["ajuste_resultado"]
                    detalhe_final["bonus"] = \
                        detalhe_final["bonus_aplicado"]
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return {"creditado": False, "motivo": motivo,
                    "detalhe": detalhe_final,
                    "pontos_antes": pontos_antes,
                    "pontos_totais": pontos_antes,
                    "patente_antes": patente_de_pontos(pontos_antes, genero),
                    "patente_depois": patente_de_pontos(pontos_antes, genero)}
        carimbo = datetime.fromtimestamp(
            agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        campos = _campos(novo)
        campos["atualizado_em"] = {"timestampValue": carimbo}
        campos_tx = _campos({"uid": uid, "tipo": "ranqueada_partida",
                             "origem": "ranqueada",
                             "partida_id": partida_id,
                             "resultado": resultado,
                             "pontos_delta": int(total_final),
                             "requisito_patente": int(
                                 detalhe_final["requisito_patente"])
                                 if detalhe_final else 0,
                             "teto_patente": int(
                                 detalhe_final["teto_patente"])
                                 if detalhe_final else 0,
                             "ajuste_teto": int(
                                 detalhe_final["ajuste_teto"])
                                 if detalhe_final else 0,
                             "gratis_delta": 0, "paga_delta": 0,
                             "xp_delta": 0})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": f"{base}/ranqueada/{uid}",
                        "fields": campos}},
            {"update": {"name": f"{base}/transacoes/{tx_id}",
                        "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            _invalidar_caches(writes)
            return {"creditado": True, "motivo": "",
                    "detalhe": detalhe_final,
                    "pontos_antes": pontos_antes,
                    "pontos_totais": novo["pontos"],
                    "patente_antes": patente_de_pontos(pontos_antes, genero),
                    "patente_depois": patente_de_pontos(novo["pontos"], genero)}
    return {"creditado": False, "motivo": "conflito",
            "detalhe": aplicar_teto_patente(
                detalhe,
                indice_patente=(perfil or {}).get("patente_indice", 0))
                if detalhe is not None else None,
            "pontos_antes": None, "pontos_totais": None,
            "patente_antes": None, "patente_depois": None}

def creditar_ranqueada(uid, partida_id, perfil, resultado, total,
                       detalhe=None):
    """Credita os pontos (sincrono; via asyncio.to_thread). Sem
    service account NAO inventa saldo local: devolve o calculo com
    creditado=false/backend_nao_configurado e patente desconhecida
    (ponto ranqueado so existe verificado no Firestore)."""
    sa = _service_account()
    if sa is None:
        with _memoria_lock:
            tx_id = id_transacao_ranqueada(uid, partida_id)
            if tx_id in _memoria.setdefault("tx_ranqueada", set()):
                motivo = "ja_creditado"
            else:
                _memoria["tx_ranqueada"].add(tx_id)
                motivo = "backend_nao_configurado"
        return {"creditado": False, "motivo": motivo,
                "detalhe": aplicar_teto_patente(
                    detalhe, indice_patente=(perfil or {}).get(
                        "patente_indice", 0))
                    if detalhe is not None else None,
                "pontos_antes": None, "pontos_totais": None,
                "patente_antes": None, "patente_depois": None}
    try:
        return _creditar_ranqueada_firestore(
            sa, uid, partida_id, perfil, resultado, total, time.time(),
            detalhe=detalhe)
    except Exception as e:  # rede/credencial: jogo nunca trava
        print("creditar_ranqueada falhou:", type(e).__name__, e)
        return {"creditado": False, "motivo": "backend_indisponivel",
                "detalhe": aplicar_teto_patente(
                    detalhe, indice_patente=(perfil or {}).get(
                        "patente_indice", 0))
                    if detalhe is not None else None,
                "pontos_antes": None, "pontos_totais": None,
                "patente_antes": None, "patente_depois": None}

_NOMES_PECA_CHESS = {chess.PAWN: "peao", chess.KNIGHT: "cavalo",
                     chess.BISHOP: "bispo", chess.ROOK: "torre",
                     chess.QUEEN: "dama", chess.KING: "rei"}
_pares_ranqueada_hoje = {}  # (dia, uid_a, uid_b) -> partidas

def _captura_do_lance(tabuleiro, lance):
    """{capturada, capturante} se o lance captura, senao None.
    Derivado do tabuleiro do servidor, antes do push (en passant
    captura peao). Promocao nao muda quem capturou (era peao)."""
    capturante = tabuleiro.piece_at(lance.from_square)
    if capturante is None:
        return None
    if tabuleiro.is_en_passant(lance):
        capturada = "peao"
    else:
        alvo = tabuleiro.piece_at(lance.to_square)
        if alvo is None:
            return None
        capturada = _NOMES_PECA_CHESS[alvo.piece_type]
    return {"capturada": capturada,
            "capturante": _NOMES_PECA_CHESS[capturante.piece_type]}

# ================= Filas (classico/ranqueada), bot disfarcado,
# piedade, anti-farm e revanche =================
# Pareamento: reais FIFO primeiro (sem faixa de patente na v1 —
# com poucos jogadores, esperar faixa mataria a fila). Fila sem par
# apos a espera curta pareia contra um BOT DO SERVIDOR disfarcado
# de jogador comum: nick plausivel (sem "bot", sem reservar nick
# unico no registro), genero/nivel/patente/skins equipadas no
# perfil do oponente (mesmos campos do perfil publico de um real),
# estilo e forca proprios, delay humano variado. NENHUMA flag de
# bot vai no protocolo visivel; a flag fica so em sala["bot"]
# (interno). O bot joga com python-chess no servidor (busca
# material/posicional com alfa-beta; profundidade e erro conforme
# a forca, que segue a patente com variacao) e os lances dele
# passam pelo MESMO _aplicar_lance do humano (regras, promocao,
# fim, recompensa, eventos).
#
# Anti-farm da ranqueada contra bot (o bot nao pode virar fabrica
# de patente): no maximo BOT_RANQUEADA_MAX_DIA partidas CREDITADAS
# por dia contra bot (contador persistido em progresso/{uid} +
# memoria). Pontos por partida seguem o teto geral de patente
# (30% do requisito do nivel atual, aplicar_teto_patente), sem
# teto fixo extra contra bot. Acima do teto diario a partida
# joga igual, so nao credita (motivo generico teto_diario, sem
# revelar bot).
#
# Piedade: sequencia de >= PIEDADE_LIMIAR resultados ruins no
# multiplayer (derrota, ou empate por afogamento SOFRIDO — rei do
# jogador afogado; empate comum nao incrementa nem reseta) faz o
# proximo bot vir bem mais fraco (forca minima, patente exibida
# baixa) e com espera menor, ate uma vitoria resetar a sequencia.
# Persistido em progresso/{uid}.sequencia_derrotas (+ memoria pra
# sem-backend/convidado com uid). Abandono so conta com partida de
# verdade (>= ONLINE_MIN_LANCES meios-lances), pra nao farmar
# piedade abandonando no lance 1. Singleplayer nao entra aqui.
ESPERA_BOT_CLASSICO_SEG = 6.0    # fila casual sem par -> bot
ESPERA_BOT_RANQUEADA_SEG = 10.0  # fila ranqueada sem par -> bot
PIEDADE_LIMIAR = 6
PIEDADE_ESPERA_FATOR = 0.35      # espera do bot com piedade ativa
BOT_RANQUEADA_MAX_DIA = 3        # partidas creditadas/dia contra bot
BOT_DELAY_MIN_SEG = 0.7          # delay "humano" do lance do bot
BOT_DELAY_MAX_SEG = 3.2
REVANCHE_VALIDADE_SEG = 60
REVANCHE_BOT_DELAY_SEG = 1.5     # bot "pensa" antes de aceitar
_piedade_memoria = {}            # uid -> sequencia (espelho/fallback)
_piedade_processadas = set()     # (uid, partida_id) ja contados
_bot_ranqueada_dia_memoria = {}  # (dia, uid) -> creditadas hoje
_bot_ranqueada_processadas = set()


# --- Foto de perfil (server-authoritative) ---
# fotos_perfil/{uid} e SERVER-ONLY (catch-all fechado das regras):
# {foto_google, foto_tipo, foto_skin_id, foto_custom_id,
# atualizado_em}. foto_google so entra da claim assinada `picture`
# de token google.com; skin so equipa se o documento dela existe no
# inventario (padrao e de fabrica); custom e o espaco futuro da
# categoria Outros (eventos/premios/venda), ainda sem concessao.
# Padrao de exibicao: sem escolha gravada, conta Google mostra a
# foto do Google; convidado/sem foto mostra o comandante (cliente).
def _foto_padrao():
    return {"tipo": "padrao", "skin_id": "", "url": "",
            "custom_id": ""}

def _foto_publica(doc, skin_possui=None):
    """Foto resolvida pra exibicao a partir do documento gravado.
    skin_possui=False (skin removida) cai pra Google/padrao."""
    doc = doc or {}
    tipo = str(doc.get("foto_tipo") or "")
    url = str(doc.get("foto_google") or "")
    if not _url_foto_google_valida(url):
        url = ""
    skin_id = str(doc.get("foto_skin_id") or "")
    custom_id = str(doc.get("foto_custom_id") or "")
    if tipo == "skin" and SKIN_ID_RE.match(skin_id) \
            and skin_possui is not False:
        return {"tipo": "skin", "skin_id": skin_id, "url": "",
                "custom_id": ""}
    if tipo == "custom" and SKIN_ID_RE.match(custom_id):
        return {"tipo": "custom", "skin_id": "", "url": "",
                "custom_id": custom_id}
    if tipo == "padrao":
        return _foto_padrao()  # escolha explicita vence o padrao Google
    if url:
        return {"tipo": "google", "skin_id": "", "url": url,
                "custom_id": ""}
    return _foto_padrao()

def _docs_foto_lote(sa, uids):
    """{uid: doc fotos_perfil ou {}} com cache + um batchGet.
    Doc AUSENTE nao entra no cache: era um dos motivos da foto
    nao aparecer pro amigo — a primeira leitura (antes do sync
    da claim gravar) cacheava {} por CACHE_FOTO_TTL e escondia
    a foto recem-gravada; com a corrida leitura/sync, o {} velho
    ainda podia ser regravado no cache depois da invalidacao."""
    saida, faltam = {}, []
    for outro_uid in dict.fromkeys(u for u in uids if u):
        doc = _cache_pegar(_cache_foto, outro_uid)
        if doc is _CACHE_MISS:
            faltam.append(outro_uid)
        else:
            saida[outro_uid] = doc or {}
    if faltam:
        docs = _ler_varios(
            sa, [f"fotos_perfil/{u}" for u in faltam])
        for outro_uid in faltam:
            doc = docs.get(f"fotos_perfil/{outro_uid}") or {}
            if doc:
                _cache_guardar(_cache_foto, outro_uid, doc,
                               CACHE_FOTO_TTL)
            else:
                _cache_apagar(_cache_foto, outro_uid)
            saida[outro_uid] = doc
    return saida

def _resolver_fotos_lote(sa, uids):
    """{uid: foto_publica}; skin equipada e conferida no
    inventario em lote (skin removida pelo dev nao continua foto)."""
    docs = _docs_foto_lote(sa, uids)
    conferir = {}
    for outro_uid, doc in docs.items():
        skin_id = str((doc or {}).get("foto_skin_id") or "")
        if str((doc or {}).get("foto_tipo") or "") == "skin" \
                and skin_id not in {f"padrao_{p}" for p in PECAS} \
                and SKIN_ID_RE.match(skin_id):
            conferir[outro_uid] = skin_id
    possui = {}
    if conferir:
        caminhos = [f"inventarios/{u}/skins/{sid}"
                    for u, sid in conferir.items()]
        lidos = _ler_varios(sa, caminhos)
        for outro_uid, skin_id in conferir.items():
            doc_skin = lidos.get(
                f"inventarios/{outro_uid}/skins/{skin_id}")
            possui[outro_uid] = bool(
                doc_skin and doc_skin.get("skin_id") == skin_id)
    return {u: _foto_publica(doc, possui.get(u))
            for u, doc in docs.items()}

def _foto_do_uid(sa, uid):
    if not uid or sa is None:
        return _foto_padrao()
    try:
        return _resolver_fotos_lote(sa, [uid]).get(
            uid, _foto_padrao())
    except Exception as e:
        print("foto do uid falhou:", type(e).__name__, e)
        return _foto_padrao()

def _write_foto(uid, doc, agora):
    campos = _campos({
        "foto_google": str(doc.get("foto_google") or ""),
        "foto_tipo": str(doc.get("foto_tipo") or "padrao"),
        "foto_skin_id": str(doc.get("foto_skin_id") or ""),
        "foto_custom_id": str(doc.get("foto_custom_id") or "")})
    campos["atualizado_em"] = {"timestampValue": _carimbo(agora)}
    return {"update": {"name": _nome_doc(f"fotos_perfil/{uid}"),
                       "fields": campos}}

def _sincronizar_foto_google(sa, uid, provedor, foto_google):
    """Grava/atualiza a foto Google da claim assinada preservando a
    escolha (skin/custom/padrao). Sem escolha ainda, vira o padrao
    Google — inclusive conta existente no proximo login."""
    if provedor != "google.com" \
            or not _url_foto_google_valida(foto_google):
        return _docs_foto_lote(sa, [uid]).get(uid, {})
    agora = time.time()
    def funcao(ler, listar, ler_bruto):
        atual = ler(f"fotos_perfil/{uid}") or {}
        if atual.get("foto_google") == foto_google and atual:
            return atual, []
        novo = dict(atual)
        novo["foto_google"] = foto_google
        if not novo.get("foto_tipo"):
            novo["foto_tipo"] = "google"
        return novo, [_write_foto(uid, novo, agora)]
    doc = _executar_transacao(
        sa, funcao, prefetch=[f"fotos_perfil/{uid}",
                f"pinturas/{uid}"])
    if doc:
        _cache_guardar(_cache_foto, uid, doc, CACHE_FOTO_TTL)
        with _cache_lock:
            _foto_sync_confirmadas[uid] = foto_google
    return doc or {}

def _sincronizar_foto_google_uid(uid, provedor, foto_google):
    sa = _service_account()
    if sa is None or not uid:
        return {}
    try:
        return _sincronizar_foto_google(
            sa, uid, provedor, foto_google)
    except Exception as e:
        print("sincronizar foto google falhou:",
              type(e).__name__, e)
        return {}

def _equipar_foto(sa, uid, reserva, dados):
    """Acao foto_equipar: cliente pede, servidor valida e grava.
    Google exige claim google.com vigente; skin exige posse no
    inventario; custom ainda nao tem concessao (Outros futuro)."""
    tipo = str((dados or {}).get("tipo") or "")
    skin_id = str((dados or {}).get("skin_id") or "")
    if tipo not in ("google", "skin", "padrao"):
        return _sis(False, "foto_invalida",
                    "Essa foto ainda não está disponível.")
    if tipo == "skin" and not SKIN_ID_RE.match(skin_id):
        return _sis(False, "foto_invalida", "Skin inválida.")
    if tipo == "google" and (
            reserva.get("provedor") != "google.com"
            or not _url_foto_google_valida(
                reserva.get("foto_google"))):
        return _sis(False, "foto_google_indisponivel",
                    "Vincule sua conta ao Google pra usar a foto "
                    "do Google.")
    agora = time.time()
    prefetch = [f"fotos_perfil/{uid}"]
    if tipo == "skin" and skin_id not in {
            f"padrao_{p}" for p in PECAS}:
        prefetch.append(f"inventarios/{uid}/skins/{skin_id}")
    def funcao(ler, listar, ler_bruto):
        atual = ler(f"fotos_perfil/{uid}") or {}
        novo = dict(atual)
        if reserva.get("provedor") == "google.com" and \
                _url_foto_google_valida(reserva.get("foto_google")):
            novo["foto_google"] = reserva["foto_google"]
        if tipo == "skin" and skin_id not in {
                f"padrao_{p}" for p in PECAS}:
            doc_skin = ler(f"inventarios/{uid}/skins/{skin_id}")
            if not doc_skin \
                    or doc_skin.get("skin_id") != skin_id \
                    or doc_skin.get("peca") not in PECAS:
                raise _AbortarTx(_sis(
                    False, "skin_nao_possui",
                    "Você ainda não tem essa skin."))
        novo["foto_tipo"] = tipo
        novo["foto_skin_id"] = skin_id if tipo == "skin" else ""
        novo["foto_custom_id"] = ""
        foto = _foto_publica(novo, True)
        return _sis(True, dados={
            "foto": foto,
            "foto_google_disponivel": bool(
                _url_foto_google_valida(novo.get("foto_google")))}), \
            [_write_foto(uid, novo, agora)]
    resultado = _executar_transacao(sa, funcao, prefetch=prefetch)
    if resultado.get("ok") and reserva.get("provedor") == "google.com" \
            and _url_foto_google_valida(reserva.get("foto_google")):
        with _cache_lock:
            _foto_sync_confirmadas[uid] = reserva["foto_google"]
    return resultado

# --- Pintura das pecas (server-authoritative) ---
# pinturas/{uid} e SERVER-ONLY (catch-all fechado das regras):
# {uid, presets:["#RRGGBB" x3], camadas:{"padrao:dama":
# {pele,iris,acessorio,sincronizadas:[...]}}, versao,
# atualizado_em}. Cliente salva via sistema pintura_salvar;
# servidor valida tudo e devolve a pintura normalizada. Preset
# aceita qualquer cor viva e tambem branco/preto (sem paleta
# fechada): so o formato hex e travado. Camada ""/null = sem
# pintura naquela camada (cor original da arte). sincronizadas
# = camadas ligadas ao preset escolhido na sala (subset de
# pele/iris/acessorio). Acessorio do pack natal e travado
# (enfeites de cor fixa): valor enviado e IGNORADO (vira "")
# e sai de sincronizadas, sem recusar o resto da pintura.
PINTURA_PRESETS_PADRAO = ["#FFFFFF", "#000000", "#8B5CF6"]
PINTURA_CAMADAS = ("pele", "iris", "acessorio")
PINTURA_MAX_CAMADAS = 48
PINTURA_MAX_BYTES = 8192
_HEX_COR_RE = re.compile(r"^#?([0-9A-Fa-f]{6}|[0-9A-Fa-f]{3})$")

def _normalizar_hex(valor):
    """'#RRGGBB' maiusculo ou None. Aceita RRGGBB e #RGB."""
    if not isinstance(valor, str):
        return None
    m = _HEX_COR_RE.match(valor.strip())
    if not m:
        return None
    digitos = m.group(1).upper()
    if len(digitos) == 3:
        digitos = "".join(c * 2 for c in digitos)
    return "#" + digitos

def _validar_presets(valor):
    """[3 hex normalizados] ou None."""
    if not isinstance(valor, (list, tuple)) or len(valor) != 3:
        return None
    presets = [_normalizar_hex(v) for v in valor]
    return presets if all(presets) else None

def _pintura_padrao():
    return {"presets": list(PINTURA_PRESETS_PADRAO), "camadas": {}}

def _packs_pintura_conhecidos():
    """{pack: {pecas com skin conhecida}} do catalogo do servidor
    (loja dinamica + pool do gacha) + pack padrao completo."""
    packs = {"padrao": set(PECAS)}
    for item in _itens_catalogo_loja().values():
        pack = str(item.get("pack") or "")
        peca = str(item.get("peca") or "")
        if pack and peca in PECAS:
            packs.setdefault(pack, set()).add(peca)
    for entrada in globals().get("GACHA_POOL", []):
        pack = str(entrada.get("pack") or "")
        peca = str(entrada.get("peca") or "")
        if pack and peca in PECAS:
            packs.setdefault(pack, set()).add(peca)
    return packs

def _normalizar_chave_camada(chave, packs):
    """'padrao:dama' canonico ou None. Aceita tambem
    'natal_dama:dama' e 'natal_dama' (skin_id) e normaliza pra
    pack:peca. Skin/peca desconhecida ou peca que nao bate com a
    skin = None."""
    if not isinstance(chave, str) or len(chave) > 80:
        return None
    texto = chave.strip().lower()
    if ":" in texto:
        esquerda, _, peca = texto.partition(":")
    else:
        esquerda, peca = texto, ""
    if peca and peca not in PECAS:
        return None
    # Forma skin_id: padrao_dama / natal_dama / item do catalogo.
    catalogo = _itens_catalogo_loja()
    if esquerda in catalogo:
        item = catalogo[esquerda]
        pack, peca_skin = str(item.get("pack") or ""), item["peca"]
        if peca and peca != peca_skin:
            return None
        return f"{pack}:{peca_skin}" if pack else None
    for pack, pecas in packs.items():
        prefixo = pack + "_"
        if esquerda.startswith(prefixo):
            peca_skin = esquerda[len(prefixo):]
            if peca_skin in pecas and (not peca
                                       or peca == peca_skin):
                return f"{pack}:{peca_skin}"
            return None
    # Forma pack:peca (a canonica do protocolo).
    if esquerda in packs and peca in packs[esquerda]:
        return f"{esquerda}:{peca}"
    return None

def validar_pintura(dados):
    """(pintura_normalizada|None, motivo). Puro/testavel."""
    if not isinstance(dados, dict):
        return None, "pintura_invalida"
    if set(dados) - {"presets", "camadas"}:
        return None, "pintura_invalida"
    try:
        tamanho = len(json.dumps(
            dados, ensure_ascii=False,
            separators=(",", ":")).encode("utf-8"))
    except (TypeError, ValueError):
        return None, "pintura_invalida"
    if tamanho > PINTURA_MAX_BYTES:
        return None, "pintura_invalida"
    presets = _validar_presets(dados.get("presets"))
    if presets is None:
        return None, "pintura_invalida"
    camadas_brutas = dados.get("camadas") or {}
    if not isinstance(camadas_brutas, dict) \
            or len(camadas_brutas) > PINTURA_MAX_CAMADAS:
        return None, "pintura_invalida"
    packs = _packs_pintura_conhecidos()
    camadas = {}
    for chave, valor in camadas_brutas.items():
        canonica = _normalizar_chave_camada(chave, packs)
        if canonica is None or canonica in camadas \
                or not isinstance(valor, dict) \
                or set(valor) - set(PINTURA_CAMADAS) \
                        - {"sincronizadas"}:
            return None, "pintura_invalida"
        camada = {}
        for nome in PINTURA_CAMADAS:
            bruto = valor.get(nome)
            if bruto is None or bruto == "":
                camada[nome] = ""
            else:
                cor = _normalizar_hex(bruto)
                if cor is None:
                    return None, "pintura_invalida"
                camada[nome] = cor
        sincronizadas = valor.get("sincronizadas") or []
        if not isinstance(sincronizadas, (list, tuple)) \
                or len(sincronizadas) > len(PINTURA_CAMADAS) \
                or any(x not in PINTURA_CAMADAS
                       for x in sincronizadas) \
                or len(set(sincronizadas)) != len(sincronizadas):
            return None, "pintura_invalida"
        camada["sincronizadas"] = list(sincronizadas)
        if canonica.startswith("natal:"):
            # Acessorio natal travado: ignora sem recusar o resto.
            camada["acessorio"] = ""
            camada["sincronizadas"] = [
                x for x in camada["sincronizadas"]
                if x != "acessorio"]
        camadas[canonica] = camada
    return {"presets": presets, "camadas": camadas}, ""

def _pintura_publica(doc):
    """Pintura exibivel de um doc pinturas/{uid} (ou padrao)."""
    if not isinstance(doc, dict) or not doc:
        return _pintura_padrao()
    pintura, _motivo = validar_pintura({
        "presets": doc.get("presets"),
        "camadas": doc.get("camadas") or {}})
    return pintura or _pintura_padrao()

def _docs_pintura_lote(sa, uids):
    """{uid: doc pinturas ou {}} com cache + um batchGet. Doc
    ausente NAO entra no cache (mesma licao da foto: cache vazio
    escondia a pintura recem-salva ate o TTL)."""
    saida, faltam = {}, []
    for outro_uid in dict.fromkeys(u for u in uids if u):
        doc = _cache_pegar(_cache_pintura, outro_uid)
        if doc is _CACHE_MISS:
            faltam.append(outro_uid)
        else:
            saida[outro_uid] = doc or {}
    if faltam:
        docs = _ler_varios(sa, [f"pinturas/{u}" for u in faltam])
        for outro_uid in faltam:
            doc = docs.get(f"pinturas/{outro_uid}") or {}
            if doc:
                _cache_guardar(_cache_pintura, outro_uid, doc,
                               CACHE_PINTURA_TTL)
            else:
                _cache_apagar(_cache_pintura, outro_uid)
            saida[outro_uid] = doc
    return saida

def _pinturas_lote(sa, uids):
    return {u: _pintura_publica(doc)
            for u, doc in _docs_pintura_lote(sa, uids).items()}

def _pintura_do_uid(sa, uid):
    if not uid or sa is None:
        return _pintura_padrao()
    try:
        return _pinturas_lote(sa, [uid]).get(
            uid, _pintura_padrao())
    except Exception as e:
        print("pintura do uid falhou:", type(e).__name__, e)
        return _pintura_padrao()

def _pintura_do_uid_sync(uid):
    return _pintura_do_uid(_service_account(), uid)

def _salvar_pintura(sa, uid, dados):
    """Acao sistema pintura_salvar: valida e grava pinturas/{uid}
    (server-only). Devolve a pintura normalizada gravada."""
    pintura, motivo = validar_pintura(dados)
    if pintura is None:
        return _sis(False, motivo or "pintura_invalida",
                    "Pintura inválida: confere os presets (3 cores "
                    "hex) e as camadas.")
    agora = time.time()
    doc = {"uid": uid, "presets": pintura["presets"],
           "camadas": pintura["camadas"], "versao": 1}
    def funcao(ler, listar, ler_bruto):
        campos = _campos(doc)
        campos["atualizado_em"] = {"timestampValue": _carimbo(agora)}
        return _sis(True, dados={
            "pintura": pintura, "presets": pintura["presets"]}), [{
            "update": {"name": _nome_doc(f"pinturas/{uid}"),
                       "fields": campos}}]
    resultado = _executar_transacao(sa, funcao)
    if resultado.get("ok"):
        _cache_guardar(_cache_pintura, uid, doc, CACHE_PINTURA_TTL)
        _cache_apagar(_cache_perfil_pub, uid)
    return resultado

def _perfil_publico_sync(uid, nome, genero, com_skins=True):
    """Perfil que o oponente ve: nome/genero/nivel/patente/skins
    equipadas. Real e bot usam os MESMOS campos (disfarce). Sem
    uid/backend: base nivel 0/Escravo, sem inventar progresso.
    xp/pontos/skins vem de cache TTL curto invalidado por escrita
    em carteira/ranqueada/inventario; na falta, batchGet
    carteira+ranqueada em paralelo com a listagem de skins."""
    genero = "F" if str(genero).upper() == "F" else "M"
    patente = patente_de_pontos(0, genero)
    perfil = {"nome": nome, "genero": genero, "nivel": 0,
              "patente": patente["nome"],
              "patente_rotulo": patente["rotulo"],
              "patente_indice": patente["indice"],
              "skins_equipadas": {}, "foto": _foto_padrao(),
              "pintura": _pintura_padrao(),
              "presets": list(PINTURA_PRESETS_PADRAO)}
    if not uid:
        return perfil
    sa = _service_account()
    if sa is None:
        return perfil
    try:
        dados = _cache_pegar(_cache_perfil_pub, uid)
        if dados is _CACHE_MISS or (com_skins
                                    and dados.get("skins") is None):
            tarefas = [lambda: _ler_varios(sa, [
                f"carteiras/{uid}", f"ranqueada/{uid}"])]
            if com_skins:
                tarefas.append(lambda: _listar_docs(
                    sa, f"inventarios/{uid}/skins"))
            resultados = _paralelo(tarefas)
            docs = resultados[0]
            skins = dados.get("skins") \
                if dados is not _CACHE_MISS else None
            if com_skins:
                skins = {}
                for skin_id, campos in resultados[1]:
                    if campos.get("equipada") and campos.get("peca") \
                            and not skin_id.startswith("padrao_"):
                        skins[campos["peca"]] = skin_id
            dados = {
                "xp": int((docs[f"carteiras/{uid}"] or {}).get(
                    "xp") or 0),
                "pontos": int((docs[f"ranqueada/{uid}"] or {}).get(
                    "pontos") or 0),
                "skins": skins,
                "foto": _foto_do_uid(sa, uid),
                "pintura": _pintura_do_uid(sa, uid)}
            _cache_guardar(_cache_perfil_pub, uid, dados,
                           CACHE_PERFIL_PUB_TTL)
        # Foto/pintura resolvidas do documento (cache proprio,
        # invalidado na escrita) a cada perfil: o cache de perfil
        # nao pode segurar foto padrao/pintura velha depois do
        # sync da claim ou de um pintura_salvar.
        dados["foto"] = _foto_do_uid(sa, uid)
        dados["pintura"] = _pintura_do_uid(sa, uid)
        perfil["nivel"] = nivel_de_xp(dados["xp"])
        patente = patente_de_pontos(dados["pontos"], genero)
        perfil.update(patente=patente["nome"],
                      patente_rotulo=patente["rotulo"],
                      patente_indice=patente["indice"],
                      skins_equipadas=dict(dados.get("skins") or {}),
                      foto=dados.get("foto") or _foto_padrao(),
                      pintura=dados.get("pintura")
                          or _pintura_padrao(),
                      presets=list((dados.get("pintura") or {})
                                   .get("presets")
                                   or PINTURA_PRESETS_PADRAO))
    except Exception as e:
        print("perfil publico falhou:", type(e).__name__, e)
    return perfil

def _pode_recompensar(sala, indice):
    """Recompensa online da sala: classico so conta Google
    (convidado/anonimo joga sem recompensa); demais salas como
    antes (qualquer uid autenticado)."""
    if not sala["uids"][indice]:
        return False
    if sala.get("classico"):
        provedores = sala.get("provedores") or ["", ""]
        return provedores[indice] == "google.com"
    return True

def _sair_sala_encerrada(ws, estado):
    """Solta a conexao de uma sala ja encerrada (indo pra fila/
    sala nova). Sala encerrada com o outro ainda dentro fica pra
    revanche dele; vazia (ou so o bot) e apagada."""
    codigo = estado.get("codigo")
    if not codigo:
        return
    sala = salas.get(codigo)
    estado["codigo"] = None
    estado["cor"] = None
    if sala is None or not sala["encerrada"]:
        return
    for i, jogador in enumerate(sala["jogadores"]):
        if jogador is ws:
            sala["jogadores"][i] = None
    if all(j is None for j in sala["jogadores"]):
        _cancelar_bot(sala)
        _cancelar_cores(sala)
        salas.pop(codigo, None)

def _cancelar_tarefa(tarefa):
    if tarefa is None:
        return
    try:
        atual = asyncio.current_task()
    except RuntimeError:
        atual = None
    if tarefa is not atual and not tarefa.done():
        tarefa.cancel()

def _remover_da_fila(fila, ws=None, entrada=None):
    """Remove entrada(s) da fila e cancela o timer do bot."""
    removidas = [e for e in fila
                 if e is entrada or (ws is not None and e["ws"] is ws)]
    for e in removidas:
        fila.remove(e)
        _cancelar_tarefa(e.get("tarefa_bot"))
    return bool(removidas)

def _remover_uid_das_filas(uid):
    for fila in (fila_classico, fila_ranqueada):
        for e in [x for x in fila if uid and x["uid"] == uid]:
            _remover_da_fila(fila, entrada=e)

async def _nova_entrada_fila(ws, estado, uid, provedor, perfil, modo):
    """Entrada de fila com perfil publico e sequencia de piedade
    lidos do servidor (base do pareamento e do bot disfarcado)."""
    if uid:
        publico, sequencia = await asyncio.gather(
            asyncio.to_thread(_perfil_publico_sync, uid,
                              perfil["nome"], perfil["genero"]),
            asyncio.to_thread(_ler_piedade_sync, uid))
    else:
        publico = await asyncio.to_thread(
            _perfil_publico_sync, uid, perfil["nome"],
            perfil["genero"])
        sequencia = 0
    estado["nome"] = perfil["nome"]
    estado["genero"] = perfil["genero"]
    return {"ws": ws, "estado": estado, "uid": uid,
            "provedor": provedor, "nome": perfil["nome"],
            "genero": perfil["genero"], "perfil": publico,
            "patente_indice": publico["patente_indice"],
            "nivel": publico["nivel"],
            "piedade_seq": sequencia, "modo": modo,
            "desde": time.time(), "tarefa_bot": None}

def _montar_sala_fila(lados, modo, bot=None):
    """lados = [brancas, pretas], cada um {ws|None, uid, perfil,
    provedor, estado?}. Cria a sala iniciada; quem chama avisa."""
    codigo = novo_codigo()
    sala = {"codigo": codigo,
            "jogadores": [lados[0]["ws"], lados[1]["ws"]],
            "perfis": [lados[0]["perfil"], lados[1]["perfil"]],
            "uids": [lados[0]["uid"], lados[1]["uid"]],
            "cores": None,
            "cor_presets_pendentes": [
                lados[0].get("cor_presets"),
                lados[1].get("cor_presets")],
            "provedores": [lados[0].get("provedor", ""),
                           lados[1].get("provedor", "")],
            "ranqueada": modo == "ranqueada",
            "ranqueada_creditada": False,
            "classico": modo == "classico",
            "bot": bot, "revanche": None, "abandono": False,
            "capturas": [[], []],
            "partida_id": secrets.token_hex(16),
            "recompensada": False, "tabuleiro": chess.Board(),
            "iniciou": True, "encerrada": False}
    salas[codigo] = sala
    return codigo, sala

async def _avisar_pareado(codigo, sala, lados, modo):
    _inicializar_cores_sala(codigo, sala)
    for i, lado in enumerate(lados):
        if lado["ws"] is None:
            continue
        estado = lado.get("estado") or conexoes.get(lado["ws"])
        if estado is not None:
            _remover_presenca(lado["ws"], estado)
            estado.update(codigo=codigo, cor=(i == 0),
                          uid=lado["uid"])
        await enviar(lado["ws"], {
            "tipo": f"{modo}_pareado", "codigo": codigo,
            "cor": "brancas" if i == 0 else "pretas",
            "pronta": True, "fen": sala["tabuleiro"].fen(),
            "partida_id": sala["partida_id"],
            "token_retomada": _emitir_token_retomada(sala, i),
            "janela_retomada_seg": JANELA_RETOMADA_SEG,
            **info_sala(sala, i)})
    await _enviar_cor_estado(codigo, sala)

async def _tentar_parear(fila, modo):
    """FIFO: pareia os dois primeiros reais compativeis (mesmo uid
    nao joga contra si; convidado sem uid pareia normal)."""
    while len(fila) >= 2 and len(salas) < MAX_SALAS:
        par = None
        for i in range(len(fila)):
            for j in range(i + 1, len(fila)):
                a, b = fila[i], fila[j]
                if a["uid"] and a["uid"] == b["uid"]:
                    continue
                if a["estado"].get("codigo") is not None \
                        or b["estado"].get("codigo") is not None:
                    continue
                par = (a, b)
                break
            if par:
                break
        if par is None:
            return
        a, b = par
        _remover_da_fila(fila, entrada=a)
        _remover_da_fila(fila, entrada=b)
        ordem = [a, b] if secrets.choice([True, False]) else [b, a]
        lados = [{"ws": e["ws"], "uid": e["uid"],
                  "perfil": e["perfil"], "provedor": e["provedor"],
                  "cor_presets": e.get("cor_presets"),
                  "estado": e["estado"]} for e in ordem]
        codigo, sala = _montar_sala_fila(lados, modo)
        await _avisar_pareado(codigo, sala, lados, modo)

async def _tentar_parear_ranqueada():
    await _tentar_parear(fila_ranqueada, "ranqueada")

async def _tentar_parear_classico():
    await _tentar_parear(fila_classico, "classico")

def _espera_bot(entrada, modo):
    base = ESPERA_BOT_CLASSICO_SEG if modo == "classico" \
        else ESPERA_BOT_RANQUEADA_SEG
    if entrada.get("piedade_seq", 0) >= PIEDADE_LIMIAR:
        base *= PIEDADE_ESPERA_FATOR
    return base

def _agendar_bot_fila(entrada, modo):
    """Timer do bot disfarcado: se a entrada seguir na fila sem
    par apos a espera, pareia contra bot. Pareou/saiu: no-op."""
    fila = fila_classico if modo == "classico" else fila_ranqueada
    async def esperar():
        try:
            await asyncio.sleep(_espera_bot(entrada, modo))
            while entrada in fila:
                if entrada["estado"].get("codigo") is not None:
                    _remover_da_fila(fila, entrada=entrada)
                    return
                if len(salas) < MAX_SALAS:
                    await _criar_partida_bot(entrada, modo)
                    return
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            pass
    entrada["tarefa_bot"] = asyncio.create_task(esperar())

# --- Perfil do bot disfarcado ---
_BOT_NICKS_BASE = [
    "Lucas", "Ana", "Pedro", "Maria", "Joao", "Rafa", "Bia", "Leo",
    "Gabi", "Thiago", "Larissa", "Felipe", "Camila", "Bruno",
    "Juliana", "Caio", "Duda", "Enzo", "Alice", "Miguel", "Sophia",
    "Arthur", "Helena", "Davi", "Laura", "Manuela", "Heitor",
    "Gabriel", "Samuel", "Lorena", "Ryan", "Yasmin", "Vitor",
    "Nathan", "Pietra", "Kaua", "Agatha", "Otavio", "Maya",
    "Enrico", "Liz", "Ravi", "Noah", "Theo", "Ayla", "Gael",
    "Breno", "Melissa", "Igor", "Talita", "Renan", "Diego",
    "Rodrigo", "Aline", "Marcos", "Andre", "Carla", "Fabio",
    "Renata", "Gustavo", "Tatiane", "Leandro", "Vanessa",
    "Cristina", "Eduardo", "Mariana", "Vinicius", "Beatriz",
    "Matheus", "Amanda", "Ricardo", "Leticia", "DarkLord",
    "Shadow", "Fenix", "Lobo", "Tigre", "Falcao", "Raio", "Noite",
    "Vortex", "Pixel", "Neon", "Raven", "Wolf", "Dragon", "Knight",
    "Rainha", "Mestre", "Lenda", "Fera", "Astro", "Cometa",
    "Panda", "Lince", "Jaguar", "Coruja", "Aguia", "Falcon",
]
_BOT_ESTILOS = ["defensivo", "agressivo", "posicional", "erratico",
                "tatico", "calmo"]

def _gerar_nick_bot(evitar=()):
    """Nick plausivel 3-8, sem 'bot', fora dos nomes em uso agora.
    Nao reserva nada no registro de nomes (unicidade e dos reais)."""
    em_uso = {str(n).lower() for n in evitar}
    for sala in salas.values():
        for perfil in sala["perfis"]:
            if perfil:
                em_uso.add(perfil["nome"].lower())
    for fila in (fila_classico, fila_ranqueada):
        for e in fila:
            em_uso.add(e["nome"].lower())
    for estado in conexoes.values():
        if estado.get("nome"):
            em_uso.add(estado["nome"].lower())
    for _tentativa in range(200):
        base = _rng.choice(_BOT_NICKS_BASE)
        sorteio = _rng.random()
        if sorteio < 0.35:
            nick = base
        elif sorteio < 0.7:
            nick = f"{base}{_rng.randint(2, 99)}"
        elif sorteio < 0.85:
            nick = f"{base}_{_rng.choice('abcdefghjkmnpqrstuvwxyz')}"
        else:
            nick = f"{base}{_rng.choice(['x', 'z', '07', '10', '99', 'pro', 'gg'])}"
        if not NOME_RE.match(nick) or "bot" in nick.lower():
            continue
        if nick.lower() in em_uso:
            continue
        return nick
    return f"Jogador{_rng.randint(100, 999)}"[:8]

def _nick_bot_livre_sync(nick):
    """True se o nick nao e de conta registrada (consulta, sem
    reservar). Sem backend/erro: True (nao trava o pareamento)."""
    sa = _service_account()
    if sa is None:
        return True
    try:
        return _resolver_nick(sa, nick) is None
    except Exception:
        return True

def _gerar_bot(entrada, modo, nick):
    """(perfil_publico, interno) do bot: patente perto da do
    jogador (classico/convidado: faixa baixa-media), nivel e skins
    coerentes com a patente, estilo e forca com variacao. Piedade
    ativa: patente exibida baixa e forca minima."""
    piedade = entrada.get("piedade_seq", 0) >= PIEDADE_LIMIAR
    indice_jogador = int(entrada.get("patente_indice") or 0)
    if piedade:
        indice = max(0, indice_jogador - _rng.randint(8, 16))
        indice = min(indice, _rng.randint(0, 5))
        forca = _rng.uniform(0.03, 0.16)
    elif modo == "ranqueada":
        indice = max(0, min(PATENTE_INDICE_MAXIMO,
                            indice_jogador + _rng.randint(-3, 3)))
        forca = 0.10 + 0.82 * (indice / PATENTE_INDICE_MAXIMO) \
            + _rng.uniform(-0.09, 0.09)
    else:
        # Classico: acompanha o jogador se ele tem patente, senao
        # faixa baixa-media variada (convidado nao enfrenta mestre).
        if indice_jogador > 0:
            indice = max(0, min(PATENTE_INDICE_MAXIMO,
                                indice_jogador + _rng.randint(-4, 2)))
        else:
            indice = _rng.randint(0, 14)
        forca = 0.08 + 0.78 * (indice / PATENTE_INDICE_MAXIMO) \
            + _rng.uniform(-0.10, 0.10)
    forca = max(0.03, min(0.97, forca))
    genero = _rng.choice(["M", "F"])
    patente = patente_de_pontos(limiar_patente(indice), genero)
    nivel = max(0, min(80, round(indice * 0.75
                                 + _rng.uniform(-2, 6))))
    # Skins equipadas conforme patente: baixa padrao; alta pode ter
    # as de Natal (as unicas alem do padrao hoje).
    skins = {}
    if indice >= 30:
        skins = {peca: f"natal_{peca}" for peca in PECAS}
    elif indice >= 21 and _rng.random() < 0.6:
        peca = _rng.choice(PECAS)
        skins = {peca: f"natal_{peca}"}
    presets_bot = _rng.sample([
        "#FFFFFF", "#000000", "#EF4444", "#F97316", "#FACC15",
        "#22C55E", "#06B6D4", "#3B82F6", "#8B5CF6", "#EC4899"], 3)
    perfil = {"nome": nick, "genero": genero, "nivel": nivel,
              "patente": patente["nome"],
              "patente_rotulo": patente["rotulo"],
              "patente_indice": indice, "skins_equipadas": skins,
              "foto": _foto_padrao(),
              "pintura": {"presets": presets_bot, "camadas": {}},
              "presets": presets_bot}
    interno = {"estilo": _rng.choice(_BOT_ESTILOS), "forca": forca,
               "patente_indice": indice, "piedade": piedade,
               "tarefa": None, "indice": None}
    return perfil, interno

async def _criar_partida_bot(entrada, modo):
    fila = fila_classico if modo == "classico" else fila_ranqueada
    if entrada not in fila \
            or entrada["estado"].get("codigo") is not None:
        return False
    nick = _gerar_nick_bot(evitar=[entrada["nome"]])
    for _tentativa in range(3):
        if await asyncio.to_thread(_nick_bot_livre_sync, nick):
            break
        nick = _gerar_nick_bot(evitar=[entrada["nome"], nick])
    if entrada not in fila \
            or entrada["estado"].get("codigo") is not None:
        return False
    _remover_da_fila(fila, entrada=entrada)
    perfil_bot, interno = _gerar_bot(entrada, modo, nick)
    humano = {"ws": entrada["ws"], "uid": entrada["uid"],
              "perfil": entrada["perfil"],
              "provedor": entrada["provedor"],
              "cor_presets": entrada.get("cor_presets"),
              "estado": entrada["estado"]}
    bot_lado = {"ws": None, "uid": None, "perfil": perfil_bot,
                "provedor": "", "estado": None}
    lados = [humano, bot_lado] if secrets.choice([True, False]) \
        else [bot_lado, humano]
    codigo, sala = _montar_sala_fila(lados, modo, bot=interno)
    interno["indice"] = 0 if lados[0] is bot_lado else 1
    await _avisar_pareado(codigo, sala, lados, modo)
    interno["tarefa"] = asyncio.create_task(_loop_bot(codigo))
    return True

def _cancelar_bot(sala):
    bot = sala.get("bot")
    if bot:
        _cancelar_tarefa(bot.get("tarefa"))
        bot["tarefa"] = None

# --- Escolha de cor na sala (multiplayer) ---
# Toda sala iniciada (fila classico/ranqueada incl. bot
# disfarcado, personalizada por codigo, convite de amigo e
# revanche) entra em escolha de cor antes do primeiro lance:
# cada lado tem 3 presets (da pintura salva no servidor; convidado
# sem conta pode mandar cor_presets validados so pra sala) e uma
# escolha inicial aleatoria, diferente da do oponente se possivel.
# Protocolo:
#   servidor -> ambos {"tipo":"cor_estado", codigo, minha,
#     oponente, minha_indice, oponente_indice, presets_minhas,
#     presets_oponente, confirmado_meu, confirmado_minha,
#     confirmado_mine, confirmado_oponente, prazo (epoch|null),
#     prazo_seg_restante, final:false, pedido|null}
#   cliente -> {"tipo":"cor_escolher","indice":0..2}
#     (mesma cor do oponente = cor_erro/mesma_cor + cor_estado)
#   cliente -> {"tipo":"cor_pedir","indice":0..2}  (indice nos
#     MEUS presets da cor que o oponente esta usando)
#     -> oponente {"tipo":"cor_pedido","nome":..,"de_nome":..,
#        "cor":"#RRGGBB","indice":..} + cor_estado pros dois
#   cliente -> {"tipo":"cor_pedido_responder","aceita":bool}
#     (aceitar troca: quem pediu fica com a cor, o outro pega uma
#     cor diferente dos presets dele; recusar avisa quem pediu
#     com cor_pedido_recusado)
#   cliente -> {"tipo":"cor_confirmar"} (trava a minha escolha;
#     o primeiro a confirmar inicia prazo de COR_PRAZO_SEG no
#     servidor; os dois confirmados ou o prazo vencendo finaliza)
#   cliente -> {"tipo":"cor_presets","presets":[3 hex],"token"?}
#     (autenticado: so aceita se igual aos presets salvos na
#     pintura do servidor; convidado: presets validados da sala)
#   cliente -> {"tipo":"cor_estado"} (pede reenvio)
#   servidor -> ambos {"tipo":"cor_final", minha, oponente,
#     minha_indice, oponente_indice, presets_minhas,
#     presets_oponente, confirmado_*, prazo:null, final:true}
# Lance (humano ou bot) so libera depois do cor_final. Bot
# disfarcado escolhe cor diferente e confirma apos delay curto
# (o que tambem inicia o prazo pro humano). Reconexao reenvia
# cor_estado/cor_final. Singleplayer nao passa por aqui.
# DESATIVADA 2026-12-19 (Badking): visual atual, sem escolha
# de cor, lance liberado direto. Religar junto do cliente.
PINTURA_ATIVA = True  # so Dama/Torre classicas no cliente
COR_PRAZO_SEG = 15.0
COR_BOT_DELAY_MIN_SEG = 0.8
COR_BOT_DELAY_MAX_SEG = 1.8
MENSAGENS_COR = {
    "sem_partida": "Sem partida pra escolher cor.",
    "aguardando_oponente": "Espera o oponente entrar pra escolher a cor.",
    "cor_invalida": "Cor inválida.",
    "mesma_cor": "Essa cor já é do oponente. Escolhe outra ou pede a cor dele.",
    "cor_travada": "Tua cor já está confirmada.",
    "cor_finalizada": "A cor já foi finalizada.",
    "cor_pedido_invalido": "Só dá pra pedir a cor que o oponente está usando.",
    "cor_pedido_pendente": "Já tem um pedido de cor pendente.",
    "cor_sem_pedido": "Nenhum pedido de cor pendente.",
    "cor_presets_invalidos": "Presets inválidos: manda 3 cores hex.",
    "cor_presets_divergentes": "Presets diferentes dos salvos na tua pintura.",
    "sem_login": "Sessão inválida. Entra de novo.",
}

def _mensagem_cor(motivo):
    return MENSAGENS_COR.get(motivo, "Não consegui trocar a cor.")

def _presets_do_perfil(perfil):
    presets = _validar_presets(
        ((perfil or {}).get("pintura") or {}).get("presets"))
    return presets or list(PINTURA_PRESETS_PADRAO)

def _novo_estado_cores(presets_lados, escolhas=None):
    """Estado puro da escolha de cor (testavel sem sala/WS)."""
    presets = []
    for lado in presets_lados:
        presets.append(_validar_presets(lado)
                       or list(PINTURA_PRESETS_PADRAO))
    if escolhas is None:
        primeira = _rng.randrange(3)
        diferentes = [i for i in range(3)
                      if presets[1][i] != presets[0][primeira]]
        segunda = _rng.choice(diferentes) if diferentes \
            else _rng.randrange(3)
        escolhas = [primeira, segunda]
    return {"presets": presets,
            "escolhas": [int(escolhas[0]) % 3,
                         int(escolhas[1]) % 3],
            "confirmados": [False, False],
            "prazo": None, "prazo_epoch": None,
            "final": False, "pedido": None,
            "tarefa_prazo": None, "tarefa_bot": None}

def _cor_do_lado(cores, indice):
    return cores["presets"][indice][cores["escolhas"][indice]]

def _indice_cor_diferente(cores, indice, evitar_hex):
    opcoes = [i for i in range(3)
              if cores["presets"][indice][i] != evitar_hex]
    return _rng.choice(opcoes) if opcoes else None

def _cores_finalizadas(sala):
    if not PINTURA_ATIVA:
        return True
    cores = (sala or {}).get("cores")
    return bool(cores and cores.get("final"))

def _cancelar_cores(sala):
    cores = (sala or {}).get("cores")
    if not cores:
        return
    for campo in ("tarefa_prazo", "tarefa_bot"):
        tarefa = cores.get(campo)
        if tarefa is not None:
            try:
                atual = asyncio.current_task()
            except RuntimeError:
                atual = None
            if tarefa is not atual and not tarefa.done():
                tarefa.cancel()
            cores[campo] = None

def _inicializar_cores_sala(codigo, sala, presets_lados=None):
    """Cria sala["cores"] uma vez (presets pendentes da entrada >
    pintura do perfil publico) e agenda a confirmacao do bot."""
    if sala.get("cores"):
        return sala["cores"]
    sala.setdefault("codigo", codigo)
    pendentes = sala.get("cor_presets_pendentes") or [None, None]
    if presets_lados is None:
        presets_lados = [
            pendentes[i] or _presets_do_perfil(sala["perfis"][i])
            for i in (0, 1)]
    cores = _novo_estado_cores(presets_lados)
    if not PINTURA_ATIVA:
        cores["final"] = True
        cores["confirmados"] = [True, True]
    sala["cores"] = cores
    bot = sala.get("bot") if PINTURA_ATIVA else None
    if bot and bot.get("indice") in (0, 1):
        _agendar_bot_cor(codigo, sala)
    return cores

def _cor_payload_para(sala, indice):
    """cor_estado (ou cor_final, se ja finalizou) do ponto de
    vista do lado `indice`."""
    if sala.get("iniciou") and not sala.get("cores"):
        _inicializar_cores_sala(sala.get("codigo", ""), sala)
    cores = sala.get("cores") or _novo_estado_cores(
        [_presets_do_perfil(sala["perfis"][0]),
         _presets_do_perfil(sala["perfis"][1])],
        escolhas=[0, 1])
    outro = 1 - indice
    pedido = cores.get("pedido")
    pedido_payload = None
    if pedido:
        pedido_payload = {
            "de_mim": pedido["de"] == indice,
            "nome": pedido.get("nome", ""),
            "cor": pedido.get("cor", ""),
            "indice": pedido.get("indice")}
    restante = None
    if cores.get("prazo") is not None and not cores.get("final"):
        restante = max(0.0, cores["prazo"] - time.monotonic())
    confirmado_meu = bool(cores["confirmados"][indice])
    return {
        "tipo": "cor_final" if cores.get("final") else "cor_estado",
        "codigo": sala.get("codigo", ""),
        "minha": _cor_do_lado(cores, indice),
        "oponente": _cor_do_lado(cores, outro),
        "minha_indice": cores["escolhas"][indice],
        "oponente_indice": cores["escolhas"][outro],
        "presets_minhas": list(cores["presets"][indice]),
        "presets_oponente": list(cores["presets"][outro]),
        "confirmado_meu": confirmado_meu,
        "confirmado_minha": confirmado_meu,
        "confirmado_mine": confirmado_meu,
        "confirmado_oponente": bool(cores["confirmados"][outro]),
        "prazo": cores.get("prazo_epoch")
            if not cores.get("final") else None,
        "prazo_seg_restante": restante,
        "final": bool(cores.get("final")),
        "pedido": pedido_payload}

async def _enviar_cor_estado(codigo, sala):
    if not PINTURA_ATIVA:
        return
    for i, jogador in enumerate(sala["jogadores"]):
        if jogador is not None:
            await enviar(jogador, _cor_payload_para(sala, i))

async def _finalizar_cores(codigo, sala):
    cores = sala.get("cores")
    if not cores or cores.get("final") or sala.get("encerrada"):
        return False
    # Ultima trava: se ficou mesma cor e um lado nao confirmado
    # tem alternativa, troca ele (confirmado nunca e mexido).
    if _cor_do_lado(cores, 0) == _cor_do_lado(cores, 1):
        for i in (0, 1):
            if not cores["confirmados"][i]:
                novo = _indice_cor_diferente(
                    cores, i, _cor_do_lado(cores, 1 - i))
                if novo is not None:
                    cores["escolhas"][i] = novo
                    break
    cores["final"] = True
    cores["prazo"] = None
    cores["prazo_epoch"] = None
    cores["pedido"] = None
    tarefa = cores.get("tarefa_prazo")
    if tarefa is not None:
        try:
            atual = asyncio.current_task()
        except RuntimeError:
            atual = None
        if tarefa is not atual and not tarefa.done():
            tarefa.cancel()
        cores["tarefa_prazo"] = None
    await _enviar_cor_estado(codigo, sala)  # payload vira cor_final
    return True

def _agendar_prazo_cor(codigo, sala):
    cores = sala["cores"]
    if cores.get("tarefa_prazo") is not None or cores.get("final"):
        return
    async def esperar():
        try:
            restante = max(0.0, (cores.get("prazo") or 0)
                           - time.monotonic())
            await asyncio.sleep(restante)
        except asyncio.CancelledError:
            return
        if salas.get(codigo) is sala and not sala.get("encerrada"):
            cores["tarefa_prazo"] = None
            await _finalizar_cores(codigo, sala)
    try:
        cores["tarefa_prazo"] = asyncio.create_task(esperar())
    except RuntimeError:
        cores["tarefa_prazo"] = None

def _agendar_bot_cor(codigo, sala):
    cores = sala["cores"]
    if cores.get("tarefa_bot") is not None or cores.get("final"):
        return
    bot = sala.get("bot") or {}
    indice = bot.get("indice")
    if indice not in (0, 1):
        return
    async def confirmar_bot():
        try:
            await asyncio.sleep(_rng.uniform(
                COR_BOT_DELAY_MIN_SEG, COR_BOT_DELAY_MAX_SEG))
        except asyncio.CancelledError:
            return
        if salas.get(codigo) is not sala or sala.get("encerrada"):
            return
        cores["tarefa_bot"] = None
        # Bot sempre em cor diferente se houver alternativa.
        if _cor_do_lado(cores, indice) == _cor_do_lado(
                cores, 1 - indice):
            novo = _indice_cor_diferente(
                cores, indice, _cor_do_lado(cores, 1 - indice))
            if novo is not None:
                cores["escolhas"][indice] = novo
        await _confirmar_cor(codigo, sala, indice)
    try:
        cores["tarefa_bot"] = asyncio.create_task(confirmar_bot())
    except RuntimeError:
        cores["tarefa_bot"] = None

def _cor_escolher_estado(cores, indice, escolha):
    """(ok, motivo) puro."""
    if cores.get("final"):
        return False, "cor_finalizada"
    if type(escolha) is not int or escolha not in (0, 1, 2):
        return False, "cor_invalida"
    if cores["confirmados"][indice]:
        return False, "cor_travada"
    cor = cores["presets"][indice][escolha]
    if cor == _cor_do_lado(cores, 1 - indice) and any(
            c != cor for c in cores["presets"][indice]):
        return False, "mesma_cor"
    cores["escolhas"][indice] = escolha
    cores["pedido"] = None  # estado mudou: pedido velho nao vale
    return True, ""

def _cor_confirmar_estado(cores, indice, agora=None, epoch=None):
    """(ok, motivo, ambos_confirmados) puro. Primeiro a confirmar
    inicia o prazo de COR_PRAZO_SEG."""
    if cores.get("final"):
        return False, "cor_finalizada", True
    if cores["confirmados"][indice]:
        return True, "", all(cores["confirmados"])
    if _cor_do_lado(cores, indice) == _cor_do_lado(cores, 1 - indice):
        # Mesma cor so confirma se ninguem tem alternativa.
        if any(c != _cor_do_lado(cores, indice)
               for c in cores["presets"][indice]) or any(
               c != _cor_do_lado(cores, indice)
               for c in cores["presets"][1 - indice]):
            return False, "mesma_cor", False
    cores["confirmados"][indice] = True
    cores["pedido"] = None  # confirmado nao entra em troca
    ambos = all(cores["confirmados"])
    if not ambos and cores.get("prazo") is None:
        agora = time.monotonic() if agora is None else agora
        epoch = time.time() if epoch is None else epoch
        cores["prazo"] = agora + COR_PRAZO_SEG
        cores["prazo_epoch"] = epoch + COR_PRAZO_SEG
    return True, "", ambos

async def _confirmar_cor(codigo, sala, indice):
    cores = _inicializar_cores_sala(codigo, sala)
    ok, motivo, ambos = _cor_confirmar_estado(cores, indice)
    if not ok:
        return ok, motivo
    if ambos:
        await _finalizar_cores(codigo, sala)
    else:
        _agendar_prazo_cor(codigo, sala)
        await _enviar_cor_estado(codigo, sala)
    return True, ""

def _cor_pedir_estado(cores, indice, escolha, nome):
    """(ok, motivo) puro: pedir a cor que o oponente usa."""
    if cores.get("final"):
        return False, "cor_finalizada"
    if type(escolha) is not int or escolha not in (0, 1, 2):
        return False, "cor_invalida"
    if cores["confirmados"][indice] \
            or cores["confirmados"][1 - indice]:
        return False, "cor_travada"
    if cores.get("pedido"):
        return False, "cor_pedido_pendente"
    cor = cores["presets"][indice][escolha]
    if cor != _cor_do_lado(cores, 1 - indice):
        return False, "cor_pedido_invalido"
    cores["pedido"] = {"de": indice, "indice": escolha,
                       "cor": cor, "nome": nome}
    return True, ""

def _cor_responder_pedido_estado(cores, indice, aceita):
    """(ok, motivo, pedido) puro. Aceitar troca as cores: quem
    pediu fica com a cor pedida e quem aceitou pega uma cor
    diferente dos proprios presets (preferindo a cor antiga de
    quem pediu, se ela existir nos presets dele)."""
    pedido = cores.get("pedido")
    if cores.get("final"):
        return False, "cor_finalizada", pedido
    if not pedido or pedido["de"] == indice:
        return False, "cor_sem_pedido", pedido
    if any(cores["confirmados"]):
        cores["pedido"] = None
        return False, "cor_travada", pedido
    if not aceita:
        cores["pedido"] = None
        return True, "", pedido
    de = pedido["de"]
    cor_pedida = pedido["cor"]
    cor_antiga_de = _cor_do_lado(cores, de)
    opcoes = [i for i in range(3)
              if cores["presets"][indice][i] != cor_pedida]
    if not opcoes:
        cores["pedido"] = None
        return False, "mesma_cor", pedido
    preferida = [i for i in opcoes
                 if cores["presets"][indice][i] == cor_antiga_de]
    cores["escolhas"][indice] = preferida[0] if preferida \
        else opcoes[0]
    cores["escolhas"][de] = pedido["indice"]
    cores["pedido"] = None
    return True, "", pedido

def _validar_cor_presets_perfil(dados, uid, perfil,
                                provedor="google.com"):
    """(presets|None, motivo) pra cor_presets na entrada da fila:
    conta Google so igual ao salvo na pintura; convidado (sem uid
    ou anonimo) aceita presets validados so pra sala."""
    if not isinstance(dados, dict) or "cor_presets" not in dados:
        return None, ""
    presets = _validar_presets(dados.get("cor_presets"))
    if presets is None:
        return None, "cor_presets_invalidos"
    if uid and provedor == "google.com" \
            and presets != _presets_do_perfil(perfil):
        return None, "cor_presets_divergentes"
    return presets, ""

async def _validar_cor_presets_entrada(dados, uid,
                                       provedor="google.com"):
    """Idem pra criar/entrar (sem perfil publico ainda: confere
    na pintura salva do servidor)."""
    if not isinstance(dados, dict) or "cor_presets" not in dados:
        return None, ""
    presets = _validar_presets(dados.get("cor_presets"))
    if presets is None:
        return None, "cor_presets_invalidos"
    if uid and provedor == "google.com":
        pintura = await asyncio.to_thread(_pintura_do_uid_sync, uid)
        if presets != pintura["presets"]:
            return None, "cor_presets_divergentes"
    return presets, ""

async def _erro_cor(ws, sala, indice, motivo):
    await enviar(ws, {"tipo": "cor_erro", "motivo": motivo,
                      "mensagem": _mensagem_cor(motivo)})
    if sala is not None and indice in (0, 1) and sala.get("iniciou"):
        await enviar(ws, _cor_payload_para(sala, indice))

async def _tratar_cor(ws, estado, dados):
    codigo = estado.get("codigo")
    sala = salas.get(codigo) if codigo else None
    meu = None
    if sala is not None:
        for i, jogador in enumerate(sala["jogadores"]):
            if jogador is ws:
                meu = i
    tipo = dados.get("tipo")
    if sala is None or meu is None:
        await _erro_cor(ws, None, None, "sem_partida")
        return
    nome = (sala["perfis"][meu] or {}).get("nome", "Jogador")
    if tipo == "cor_presets":
        presets = _validar_presets(dados.get("presets"))
        if presets is None:
            await _erro_cor(ws, sala, meu, "cor_presets_invalidos")
            return
        uid_assento = sala["uids"][meu]
        provedor_assento = (sala.get("provedores")
                            or ["", ""])[meu]
        if dados.get("token"):
            identidade = await asyncio.to_thread(
                validar_identidade, dados["token"])
            if not identidade or (uid_assento
                                  and identidade["uid"] != uid_assento):
                await _erro_cor(ws, sala, meu, "sem_login")
                return
            _registrar_identidade(estado, identidade)
            uid_assento = uid_assento or identidade["uid"]
            provedor_assento = identidade.get("provedor", "")
        if uid_assento and provedor_assento == "google.com":
            pintura = await asyncio.to_thread(
                _pintura_do_uid_sync, uid_assento)
            if presets != pintura["presets"]:
                await _erro_cor(
                    ws, sala, meu, "cor_presets_divergentes")
                return
        if not sala["iniciou"]:
            sala.setdefault("cor_presets_pendentes", [None, None])
            sala["cor_presets_pendentes"][meu] = presets
            await enviar(ws, {"tipo": "cor_presets_ok",
                              "presets": presets,
                              "aguardando_oponente": True})
            return
        cores = _inicializar_cores_sala(codigo, sala)
        if cores.get("final"):
            await _erro_cor(ws, sala, meu, "cor_finalizada")
            return
        if cores["confirmados"][meu]:
            await _erro_cor(ws, sala, meu, "cor_travada")
            return
        antigos = cores["presets"][meu]
        escolha_antiga = cores["escolhas"][meu]
        cores["presets"][meu] = presets
        cores["pedido"] = None
        if _cor_do_lado(cores, meu) == _cor_do_lado(cores, 1 - meu):
            novo = _indice_cor_diferente(
                cores, meu, _cor_do_lado(cores, 1 - meu))
            if novo is not None:
                cores["escolhas"][meu] = novo
            elif cores["confirmados"][1 - meu]:
                cores["presets"][meu] = antigos
                cores["escolhas"][meu] = escolha_antiga
                await _erro_cor(ws, sala, meu, "mesma_cor")
                return
        await _enviar_cor_estado(codigo, sala)
        return
    if not sala["iniciou"]:
        await _erro_cor(ws, sala, meu, "aguardando_oponente")
        return
    cores = _inicializar_cores_sala(codigo, sala)
    if tipo == "cor_estado":
        await enviar(ws, _cor_payload_para(sala, meu))
    elif tipo == "cor_escolher":
        ok, motivo = _cor_escolher_estado(
            cores, meu, dados.get("indice"))
        if ok:
            await _enviar_cor_estado(codigo, sala)
        else:
            await _erro_cor(ws, sala, meu, motivo)
    elif tipo == "cor_pedir":
        ok, motivo = _cor_pedir_estado(
            cores, meu, dados.get("indice"), nome)
        if not ok:
            await _erro_cor(ws, sala, meu, motivo)
            return
        outro_ws = sala["jogadores"][1 - meu]
        if outro_ws is not None:
            await enviar(outro_ws, {
                "tipo": "cor_pedido", "nome": nome,
                "de_nome": nome, "cor": cores["pedido"]["cor"],
                "indice": cores["pedido"]["indice"]})
        await _enviar_cor_estado(codigo, sala)
    elif tipo == "cor_pedido_responder":
        aceita = dados.get("aceita") is True
        ok, motivo, pedido = _cor_responder_pedido_estado(
            cores, meu, aceita)
        if not ok:
            await _erro_cor(ws, sala, meu, motivo)
            if pedido and motivo == "mesma_cor":
                await _enviar_cor_estado(codigo, sala)
            return
        if not aceita and pedido:
            outro_ws = sala["jogadores"][pedido["de"]]
            if outro_ws is not None:
                await enviar(outro_ws, {
                    "tipo": "cor_pedido_recusado", "nome": nome,
                    "de_nome": nome, "cor": pedido["cor"]})
        await _enviar_cor_estado(codigo, sala)
    elif tipo == "cor_confirmar":
        ok, motivo = await _confirmar_cor(codigo, sala, meu)
        if not ok:
            await _erro_cor(ws, sala, meu, motivo)


# --- Motor do bot: material + posicional, alfa-beta ---
_VALOR_PECA_MOTOR = {chess.PAWN: 100, chess.KNIGHT: 320,
                     chess.BISHOP: 330, chess.ROOK: 500,
                     chess.QUEEN: 900, chess.KING: 0}
# Tabelas posicionais simples (perspectiva das brancas, a8..h1).
_PST = {
    chess.PAWN: [0,0,0,0,0,0,0,0, 5,10,10,-20,-20,10,10,5,
                 5,-5,-10,0,0,-10,-5,5, 0,0,0,20,20,0,0,0,
                 5,5,10,25,25,10,5,5, 10,10,20,30,30,20,10,10,
                 50,50,50,50,50,50,50,50, 0,0,0,0,0,0,0,0],
    chess.KNIGHT: [-50,-40,-30,-30,-30,-30,-40,-50,
                   -40,-20,0,5,5,0,-20,-40,
                   -30,5,10,15,15,10,5,-30,
                   -30,0,15,20,20,15,0,-30,
                   -30,5,15,20,20,15,5,-30,
                   -30,0,10,15,15,10,0,-30,
                   -40,-20,0,0,0,0,-20,-40,
                   -50,-40,-30,-30,-30,-30,-40,-50],
    chess.BISHOP: [-20,-10,-10,-10,-10,-10,-10,-20,
                   -10,5,0,0,0,0,5,-10,
                   -10,10,10,10,10,10,10,-10,
                   -10,0,10,10,10,10,0,-10,
                   -10,5,5,10,10,5,5,-10,
                   -10,0,5,10,10,5,0,-10,
                   -10,0,0,0,0,0,0,-10,
                   -20,-10,-10,-10,-10,-10,-10,-20],
    chess.ROOK: [0,0,5,10,10,5,0,0, -5,0,0,0,0,0,0,-5,
                 -5,0,0,0,0,0,0,-5, -5,0,0,0,0,0,0,-5,
                 -5,0,0,0,0,0,0,-5, -5,0,0,0,0,0,0,-5,
                 5,10,10,10,10,10,10,5, 0,0,5,10,10,5,0,0],
    chess.QUEEN: [-20,-10,-10,-5,-5,-10,-10,-20,
                  -10,0,5,0,0,5,0,-10,
                  -10,5,5,5,5,5,5,-10,
                  0,0,5,5,5,5,0,-5,
                  -5,0,5,5,5,5,0,-5,
                  -10,0,5,5,5,5,0,-10,
                  -10,0,0,0,0,0,0,-10,
                  -20,-10,-10,-5,-5,-10,-10,-20],
    chess.KING: [20,30,10,0,0,10,30,20, 20,20,0,0,0,0,20,20,
                 -10,-20,-20,-20,-20,-20,-20,-10,
                 -20,-30,-30,-40,-40,-30,-30,-20,
                 -30,-40,-40,-50,-50,-40,-40,-30,
                 -30,-40,-40,-50,-50,-40,-40,-30,
                 -30,-40,-40,-50,-50,-40,-40,-30,
                 -30,-40,-40,-50,-50,-40,-40,-30],
}

def _avaliar_motor(tabuleiro, estilo):
    """Centipeoes da perspectiva de quem move (negamax)."""
    total = 0
    for tipo_peca, valor in _VALOR_PECA_MOTOR.items():
        pst = _PST[tipo_peca]
        for casa in tabuleiro.pieces(tipo_peca, chess.WHITE):
            total += valor + pst[chess.square_mirror(casa)]
        for casa in tabuleiro.pieces(tipo_peca, chess.BLACK):
            total -= valor + pst[casa]
    if estilo in ("defensivo", "calmo"):
        # Escudo de peoes ao redor do rei vale mais.
        for cor, sinal in ((chess.WHITE, 1), (chess.BLACK, -1)):
            rei = tabuleiro.king(cor)
            if rei is None:
                continue
            escudo = sum(1 for casa in chess.SquareSet(
                chess.BB_KING_ATTACKS[rei])
                if tabuleiro.piece_at(casa) == chess.Piece(
                    chess.PAWN, cor))
            total += sinal * 12 * escudo
    elif estilo in ("agressivo", "tatico"):
        # Pecas atacando a vizinhanca do rei inimigo valem mais.
        for cor, sinal in ((chess.WHITE, 1), (chess.BLACK, -1)):
            rei_inimigo = tabuleiro.king(not cor)
            if rei_inimigo is None:
                continue
            zona = chess.BB_KING_ATTACKS[rei_inimigo] \
                | chess.BB_SQUARES[rei_inimigo]
            pressao = 0
            for casa in chess.SquareSet(zona):
                if tabuleiro.attackers(cor, casa):
                    pressao += 1
            total += sinal * 7 * pressao
    return total if tabuleiro.turn == chess.WHITE else -total

def _ordenar_lances_motor(tabuleiro, lances):
    def chave(lance):
        pontos = 0
        capturada = tabuleiro.piece_at(lance.to_square)
        if capturada:
            capturante = tabuleiro.piece_at(lance.from_square)
            pontos += 10 * _VALOR_PECA_MOTOR[capturada.piece_type] \
                - _VALOR_PECA_MOTOR[capturante.piece_type] // 10
        if lance.promotion:
            pontos += _VALOR_PECA_MOTOR[lance.promotion]
        return -pontos
    return sorted(lances, key=chave)

def _busca_motor(tabuleiro, profundidade, alfa, beta, estilo,
                 contador, limite_nos=70000):
    contador[0] += 1
    if tabuleiro.is_checkmate():
        return -100000 - profundidade * 100
    if tabuleiro.is_stalemate() \
            or tabuleiro.is_insufficient_material() \
            or tabuleiro.can_claim_fifty_moves() \
            or tabuleiro.can_claim_threefold_repetition():
        return 0
    if profundidade == 0 or contador[0] > limite_nos:
        return _avaliar_motor(tabuleiro, estilo)
    melhor = -10 ** 9
    for lance in _ordenar_lances_motor(
            tabuleiro, list(tabuleiro.legal_moves)):
        tabuleiro.push(lance)
        pontos = -_busca_motor(tabuleiro, profundidade - 1,
                                -beta, -alfa, estilo, contador,
                                limite_nos)
        tabuleiro.pop()
        if pontos > melhor:
            melhor = pontos
        if melhor > alfa:
            alfa = melhor
        if alfa >= beta:
            break
    return melhor

def _escolher_lance_bot(tabuleiro, interno):
    """Lance legal do bot conforme forca/estilo, ou None sem
    lances. Forca baixa = busca rasa + tolerancia/blunder altos
    (erra como humano fraco); forca alta = busca funda, quase
    sempre o melhor lance que enxerga."""
    lances = list(tabuleiro.legal_moves)
    if not lances:
        return None
    forca = float(interno.get("forca", 0.4))
    estilo = interno.get("estilo", "posicional")
    # Blunder ocasional dos fracos (nunca dos fortes).
    prob_blunder = max(0.0, (1.0 - forca) * 0.16 - 0.02)
    if estilo == "erratico":
        prob_blunder += 0.05
    if _rng.random() < prob_blunder:
        return _rng.choice(lances)
    profundidade = 1 if forca < 0.30 else 2 if forca < 0.72 else 3
    contador = [0]
    avaliados = []
    for lance in _ordenar_lances_motor(tabuleiro, lances):
        tabuleiro.push(lance)
        if tabuleiro.is_checkmate():
            # Mate na raiz vale mais que mate forcado mais fundo
            # (a busca pontua mate futuro em ~100000+profundidade).
            pontos = 101000 + profundidade * 100
        else:
            pontos = -_busca_motor(
                tabuleiro, profundidade - 1, -10 ** 9, 10 ** 9,
                estilo, contador)
            # Vieses de estilo na raiz (pequenos: nao trocam peca
            # de graca so pelo estilo, mas mudam o gosto).
            if estilo in ("agressivo", "tatico"):
                if tabuleiro.is_check():
                    pontos += 25
            if estilo == "defensivo" and tabuleiro.is_castling(
                    tabuleiro.peek()):
                pontos += 35
            if estilo == "posicional" and lance.to_square in (
                    chess.D4, chess.E4, chess.D5, chess.E5,
                    chess.C4, chess.F4, chess.C5, chess.F5):
                pontos += 12
            if estilo == "erratico":
                pontos += _rng.uniform(-70, 70)
        tabuleiro.pop()
        avaliados.append((pontos, lance))
    avaliados.sort(key=lambda item: -item[0])
    melhor = avaliados[0][0]
    # Mate forcado avistado: nao "erra" o mate.
    if melhor >= 99000:
        return avaliados[0][1]
    tolerancia = (1.0 - forca) ** 1.5 * 340
    if estilo == "erratico":
        tolerancia += 90
    candidatos = [(pontos, lance) for pontos, lance in avaliados
                  if melhor - pontos <= tolerancia]
    if len(candidatos) == 1:
        return candidatos[0][1]
    pesos = [2.718281828 ** (-(melhor - pontos) / 55.0)
             for pontos, _lance in candidatos]
    return _rng.choices([lance for _p, lance in candidatos],
                        weights=pesos)[0]

def _delay_bot(interno):
    forca = float(interno.get("forca", 0.4))
    minimo = BOT_DELAY_MIN_SEG
    maximo = max(minimo, BOT_DELAY_MAX_SEG)
    delay = _rng.uniform(minimo, maximo) * (0.75 + 0.5 * forca)
    if interno.get("estilo") == "erratico" and _rng.random() < 0.25:
        delay *= 0.45  # as vezes joga quase no impulso
    return delay

async def _loop_bot(codigo):
    """Task do bot da sala: espera o turno, pensa (delay humano),
    calcula fora do event loop e joga pelo mesmo caminho do
    humano. Abandono/fim/revanche encerram o loop."""
    try:
        while True:
            sala = salas.get(codigo)
            if sala is None or sala["encerrada"] or not sala.get("bot"):
                return
            bot = sala["bot"]
            indice = bot["indice"]
            if not _cores_finalizadas(sala):
                _inicializar_cores_sala(codigo, sala)
                await asyncio.sleep(0.15)
                continue
            turno_bot = sala["tabuleiro"].turn == (
                chess.WHITE if indice == 0 else chess.BLACK)
            if not turno_bot:
                await asyncio.sleep(0.15)
                continue
            await asyncio.sleep(_delay_bot(bot))
            sala = salas.get(codigo)
            if sala is None or sala["encerrada"]:
                return
            tabuleiro = sala["tabuleiro"].copy()
            if tabuleiro.turn != (chess.WHITE if indice == 0
                                  else chess.BLACK):
                continue
            lance = await asyncio.to_thread(
                _escolher_lance_bot, tabuleiro, bot)
            sala = salas.get(codigo)
            if sala is None or sala["encerrada"] or lance is None:
                return
            if lance not in sala["tabuleiro"].legal_moves:
                continue
            promocao = {chess.QUEEN: "dama", chess.ROOK: "torre",
                        chess.BISHOP: "bispo",
                        chess.KNIGHT: "cavalo"}.get(
                            lance.promotion, "dama")
            de = [chess.square_file(lance.from_square),
                  7 - chess.square_rank(lance.from_square)]
            para = [chess.square_file(lance.to_square),
                    7 - chess.square_rank(lance.to_square)]
            await _aplicar_lance(codigo, sala, indice, de, para,
                                 promocao)
    except asyncio.CancelledError:
        pass

# --- Piedade e anti-farm (persistencia em progresso/{uid}) ---
def _ler_piedade_sync(uid):
    if not uid:
        return 0
    sa = _service_account()
    if sa is not None:
        try:
            progresso = _ler_doc(sa, f"progresso/{uid}")
            if progresso is not None:
                valor = int(progresso.get("sequencia_derrotas") or 0)
                _piedade_memoria[uid] = valor
                return valor
        except Exception as e:
            print("ler piedade falhou:", type(e).__name__, e)
    return int(_piedade_memoria.get(uid, 0))

def _atualizar_piedade_sync(uid, partida_id, resultado,
                            afogamento_sofrido=False):
    """Atualiza a sequencia: derrota ou afogamento sofrido +1,
    vitoria zera, empate comum mantem. Idempotente por partida."""
    if not uid:
        return 0
    chave = (uid, partida_id)
    if chave in _piedade_processadas:
        return int(_piedade_memoria.get(uid, 0))
    _piedade_processadas.add(chave)
    if len(_piedade_processadas) > 20000:
        _piedade_processadas.clear()
        _piedade_processadas.add(chave)
    ruim = resultado == "derrota" or (
        resultado == "empate" and afogamento_sofrido)
    if not ruim and resultado != "vitoria":
        return _ler_piedade_sync(uid)
    sa = _service_account()
    if sa is None:
        atual = int(_piedade_memoria.get(uid, 0))
        novo = 0 if resultado == "vitoria" else atual + 1
        _piedade_memoria[uid] = novo
        return novo
    agora = time.time()
    tx_id = _id_deterministico(uid, "piedade", partida_id)
    def funcao(ler, listar, ler_bruto):
        progresso = dict(ler(f"progresso/{uid}") or {}, uid=uid)
        atual = int(progresso.get("sequencia_derrotas") or 0)
        if ler(f"transacoes/{tx_id}") is not None:
            return atual, []
        novo = 0 if resultado == "vitoria" else atual + 1
        progresso["sequencia_derrotas"] = novo
        return novo, [
            _write_doc(f"progresso/{uid}", progresso),
            _write_tx(tx_id, uid, "piedade", "multiplayer", agora,
                      partida_id=partida_id, resultado=resultado,
                      sequencia=novo)]
    try:
        novo = _executar_transacao(sa, funcao, prefetch=[
            f"progresso/{uid}", f"transacoes/{tx_id}"])
        _piedade_memoria[uid] = int(novo)
        return int(novo)
    except Exception as e:
        print("atualizar piedade falhou:", type(e).__name__, e)
        atual = int(_piedade_memoria.get(uid, 0))
        novo = 0 if resultado == "vitoria" else atual + 1
        _piedade_memoria[uid] = novo
        return novo

def _agendar_piedade(sala, resultados, detalhe_fim):
    """Agenda a atualizacao de piedade dos humanos da sala
    (detalhe_fim="afogamento": quem esta na vez no fim sofreu)."""
    for i in (0, 1):
        uid = sala["uids"][i]
        if not uid:
            continue
        afogamento = detalhe_fim == "afogamento" and \
            sala["tabuleiro"].turn == (
                chess.WHITE if i == 0 else chess.BLACK)
        asyncio.create_task(asyncio.to_thread(
            _atualizar_piedade_sync, uid, sala["partida_id"],
            resultados[i], afogamento))

def _consumir_credito_bot_ranqueada(uid, partida_id):
    """(permitido, motivo): consome 1 dos BOT_RANQUEADA_MAX_DIA
    creditos diarios contra bot. Idempotente por partida."""
    if not uid:
        return False, "sem_login"
    if partida_id in _bot_ranqueada_processadas:
        return True, ""
    dia = _dia_utc(time.time())
    chave = (dia, uid)
    sa = _service_account()
    if sa is None:
        if _bot_ranqueada_dia_memoria.get(chave, 0) \
                >= BOT_RANQUEADA_MAX_DIA:
            return False, "teto_diario"
        _bot_ranqueada_dia_memoria[chave] = \
            _bot_ranqueada_dia_memoria.get(chave, 0) + 1
        _bot_ranqueada_processadas.add(partida_id)
        return True, ""
    agora = time.time()
    tx_id = _id_deterministico(uid, "bot_ranqueada_dia", partida_id)
    def funcao(ler, listar, ler_bruto):
        progresso = dict(ler(f"progresso/{uid}") or {}, uid=uid)
        if ler(f"transacoes/{tx_id}") is not None:
            return True, []
        hoje = int(progresso.get("bot_ranqueada_hoje") or 0) \
            if progresso.get("bot_ranqueada_dia") == dia else 0
        if hoje >= BOT_RANQUEADA_MAX_DIA:
            return False, []
        progresso.update(bot_ranqueada_dia=dia,
                         bot_ranqueada_hoje=hoje + 1)
        return True, [
            _write_doc(f"progresso/{uid}", progresso),
            _write_tx(tx_id, uid, "bot_ranqueada_dia", "ranqueada",
                      agora, partida_id=partida_id)]
    try:
        permitido = _executar_transacao(sa, funcao, prefetch=[
            f"progresso/{uid}", f"transacoes/{tx_id}"])
    except Exception as e:
        print("anti-farm bot falhou:", type(e).__name__, e)
        return False, "backend_indisponivel"
    if permitido:
        _bot_ranqueada_processadas.add(partida_id)
        _bot_ranqueada_dia_memoria[chave] = \
            _bot_ranqueada_dia_memoria.get(chave, 0) + 1
        return True, ""
    return False, "teto_diario"

# --- Lance compartilhado (humano e bot) ---
async def _aplicar_lance(codigo, sala, indice, de_bruto, para_bruto,
                         nome_promocao):
    """Valida e aplica um lance do lado `indice` (0 brancas,
    1 pretas). Devolve mensagem de erro ou None (confirmacao ja
    enviada pros humanos da sala). Fim de partida dispara
    ranqueada/recompensa/piedade/eventos como antes."""
    tabuleiro = sala["tabuleiro"]
    if sala["encerrada"]:
        return "Partida encerrada"
    if not sala["iniciou"]:
        return "O oponente ainda não entrou"
    if not _cores_finalizadas(sala):
        _inicializar_cores_sala(codigo, sala)
        await _enviar_cor_estado(codigo, sala)
        return "Escolhe e confirma a cor antes do primeiro lance"
    if tabuleiro.turn != (chess.WHITE if indice == 0 else chess.BLACK):
        return "Não é o teu turno"
    try:
        de = _casa_valida(de_bruto); para = _casa_valida(para_bruto)
        eh_promocao = _eh_promocao(tabuleiro, de, para)
        if eh_promocao and nome_promocao not in PROMOCOES:
            return "Promoção inválida"
        lance = chess.Move(
            para_casa(de[0], de[1]), para_casa(para[0], para[1]),
            promotion=PROMOCOES[nome_promocao] if eh_promocao else None)
    except (KeyError, IndexError, TypeError, ValueError):
        return "Lance malformado"
    if lance not in tabuleiro.legal_moves:
        return "Lance ilegal"
    if sala.get("ranqueada"):
        # Historico de capturas derivado do tabuleiro DO SERVIDOR
        # (nunca do cliente): alimenta base/bonus da ranqueada.
        captura = _captura_do_lance(tabuleiro, lance)
        if captura:
            sala["capturas"][indice].append(captura)
    tabuleiro.push(lance)
    resultado = ""
    detalhe_fim = ""
    if tabuleiro.is_checkmate():
        resultado = "mate_brancas" if tabuleiro.turn == chess.BLACK \
            else "mate_pretas"
    elif tabuleiro.is_stalemate():
        resultado = "empate"
        detalhe_fim = "afogamento"
        # Quem moveu afogou o rei inimigo (evento afogar_rei);
        # minimo de lances anti-farm, idempotente por partida.
        uid_movedor = sala["uids"][indice]
        if uid_movedor and len(tabuleiro.move_stack) \
                >= ONLINE_MIN_LANCES:
            asyncio.create_task(asyncio.to_thread(
                registrar_afogamento_online, uid_movedor,
                sala["partida_id"]))
    elif tabuleiro.is_insufficient_material() \
            or tabuleiro.can_claim_fifty_moves() \
            or tabuleiro.can_claim_threefold_repetition():
        resultado = "empate"
    if resultado:
        sala["encerrada"] = True
        sala["detalhe_fim"] = detalhe_fim
        res = ["empate", "empate"] if resultado == "empate" else \
            (["vitoria", "derrota"] if resultado == "mate_brancas"
             else ["derrota", "vitoria"])
        if sala.get("ranqueada") \
                and not sala.get("ranqueada_creditada"):
            sala["ranqueada_creditada"] = True
            asyncio.create_task(_finalizar_ranqueada(sala, res))
        else:
            _agendar_piedade(sala, res, detalhe_fim)
        if not sala["recompensada"] and \
                len(tabuleiro.move_stack) >= ONLINE_MIN_LANCES:
            sala["recompensada"] = True
            for i in (0, 1):
                if _pode_recompensar(sala, i):
                    asyncio.create_task(_recompensar(
                        sala["jogadores"][i], sala["uids"][i],
                        sala["partida_id"], "online", res[i]))
    confirmacao = {"tipo": "lance_confirmado", "de": de, "para": para,
                   "promocao": nome_promocao if eh_promocao else "",
                   "fen": tabuleiro.fen(), "resultado": resultado}
    for jogador in sala["jogadores"]:
        if jogador is not None:
            await enviar(jogador, confirmacao)
    return None

# --- Revanche (casual: personalizada/amigos/classico, incl. bot) ---
async def _tratar_revanche(ws, estado, dados):
    codigo = estado.get("codigo")
    sala = salas.get(codigo) if codigo else None
    meu = None
    if sala is not None:
        for i, jogador in enumerate(sala["jogadores"]):
            if jogador is ws:
                meu = i
    if sala is None or meu is None:
        await enviar(ws, {"tipo": "revanche_recusada",
                          "motivo": "sem_partida",
                          "mensagem": "Sem partida pra revanche."})
        return
    if sala.get("ranqueada"):
        # Ranqueada nunca tem revanche (nem contra bot): fila de
        # novo, pareamento novo.
        await enviar(ws, {"tipo": "revanche_recusada",
                          "motivo": "ranqueada",
                          "mensagem": "Ranqueada não tem revanche. Entra na fila de novo pra próxima."})
        return
    if not sala["encerrada"]:
        await enviar(ws, {"tipo": "revanche_recusada",
                          "motivo": "partida_em_andamento",
                          "mensagem": "Termina a partida primeiro."})
        return
    outro = 1 - meu
    if dados.get("tipo") == "revanche_pedir":
        pendente = sala.get("revanche")
        if pendente and pendente["de"] == outro:
            # Os dois pediram: aceita direto.
            await _aceitar_revanche(codigo, sala)
            return
        if pendente and pendente["de"] == meu:
            return  # ja pediu, esperando resposta/expiracao
        sala["revanche"] = {
            "de": meu,
            "tarefa": asyncio.create_task(
                _expirar_revanche(codigo, sala))}
        nome = (sala["perfis"][meu] or {}).get("nome", "Jogador")
        if sala.get("bot") and sala["bot"]["indice"] == outro:
            # Bot disfarcado aceita a revanche apos uma pausa
            # humana (mesmo oponente, cores trocadas).
            asyncio.create_task(_responder_revanche_bot(codigo, sala))
        elif sala["jogadores"][outro] is not None:
            await enviar(sala["jogadores"][outro], {
                "tipo": "revanche_pedido", "de_nome": nome,
                "codigo": codigo})
        else:
            sala["revanche"] = None
            await enviar(ws, {"tipo": "revanche_recusada",
                              "motivo": "oponente_saiu",
                              "mensagem": "O oponente saiu."})
        return
    # revanche_responder
    pendente = sala.get("revanche")
    if not pendente or pendente["de"] != outro:
        await enviar(ws, {"tipo": "revanche_recusada",
                          "motivo": "sem_pedido",
                          "mensagem": "Nenhum pedido de revanche pendente."})
        return
    if dados.get("aceitar") is True:
        if sala["jogadores"][outro] is None and not sala.get("bot"):
            _cancelar_tarefa(pendente.get("tarefa"))
            sala["revanche"] = None
            await enviar(ws, {"tipo": "revanche_recusada",
                              "motivo": "oponente_saiu",
                              "mensagem": "O oponente saiu."})
            return
        await _aceitar_revanche(codigo, sala)
    else:
        _cancelar_tarefa(pendente.get("tarefa"))
        sala["revanche"] = None
        for jogador in sala["jogadores"]:
            if jogador is not None:
                await enviar(jogador, {
                    "tipo": "revanche_recusada", "motivo": "recusada",
                    "mensagem": "Revanche recusada."})

async def _expirar_revanche(codigo, sala):
    try:
        await asyncio.sleep(REVANCHE_VALIDADE_SEG)
    except asyncio.CancelledError:
        return
    if salas.get(codigo) is not sala or not sala.get("revanche"):
        return
    sala["revanche"] = None
    for jogador in sala["jogadores"]:
        if jogador is not None:
            await enviar(jogador, {
                "tipo": "revanche_recusada", "motivo": "expirada",
                "mensagem": "Pedido de revanche expirou."})

async def _responder_revanche_bot(codigo, sala):
    await asyncio.sleep(REVANCHE_BOT_DELAY_SEG)
    if salas.get(codigo) is not sala or not sala.get("revanche"):
        return
    await _aceitar_revanche(codigo, sala)

async def _aceitar_revanche(codigo_antigo, sala_antiga):
    """Nova sala casual com os mesmos jogadores, cores trocadas."""
    pendente = sala_antiga.get("revanche") or {}
    _cancelar_tarefa(pendente.get("tarefa"))
    sala_antiga["revanche"] = None
    bot = sala_antiga.get("bot")
    if bot:
        _cancelar_bot(sala_antiga)
    # Lados novos: quem era brancas vira pretas e vice-versa.
    cores_antigas = sala_antiga.get("cores") or {}
    lados = []
    for novo_indice, velho_indice in enumerate((1, 0)):
        ws_lado = sala_antiga["jogadores"][velho_indice]
        lados.append({
            "ws": ws_lado, "uid": sala_antiga["uids"][velho_indice],
            "perfil": sala_antiga["perfis"][velho_indice],
            "provedor": (sala_antiga.get("provedores")
                         or ["", ""])[velho_indice],
            "cor_presets": (cores_antigas.get("presets")
                            or [None, None])[velho_indice],
            "estado": conexoes.get(ws_lado) if ws_lado else None})
    modo = "classico" if sala_antiga.get("classico") else "casual"
    novo_bot = None
    if bot:
        novo_bot = dict(bot, tarefa=None)
        novo_bot["indice"] = 0 if bot["indice"] == 1 else 1
    codigo, sala = _montar_sala_fila(
        lados, "classico" if modo == "classico" else "casual",
        bot=novo_bot)
    if modo != "classico":
        sala["classico"] = False
    _inicializar_cores_sala(codigo, sala)
    # Sala antiga sai de cena (os dois ja estao na nova).
    _cancelar_cores(sala_antiga)
    salas.pop(codigo_antigo, None)
    for i, lado in enumerate(lados):
        if lado["ws"] is None:
            continue
        estado = lado.get("estado") or conexoes.get(lado["ws"])
        if estado is not None:
            _remover_presenca(lado["ws"], estado)
            estado.update(codigo=codigo, cor=(i == 0),
                          uid=lado["uid"])
        await enviar(lado["ws"], {
            "tipo": "revanche_aceita", "codigo": codigo,
            "cor": "brancas" if i == 0 else "pretas",
            "pronta": True, "fen": sala["tabuleiro"].fen(),
            "partida_id": sala["partida_id"],
            "token_retomada": _emitir_token_retomada(sala, i),
            "janela_retomada_seg": JANELA_RETOMADA_SEG,
            **info_sala(sala, i)})
    await _enviar_cor_estado(codigo, sala)
    if novo_bot:
        novo_bot["tarefa"] = asyncio.create_task(_loop_bot(codigo))


def _finalizar_abandono(sala, saiu):
    """Abandono ranqueado: derrota de quem saiu, vitoria de quem
    ficou, credito dos dois (idempotente por partida)."""
    if sala.get("ranqueada_creditada") or sala["encerrada"]:
        return False
    if not _cores_finalizadas(sala):
        # Ainda escolhendo cor: partida nao liberou, sem credito.
        sala["encerrada"] = True
        _cancelar_cores(sala)
        return False
    sala["ranqueada_creditada"] = True
    sala["encerrada"] = True
    sala["abandono"] = True
    res = ["derrota", "vitoria"] if saiu == 0 else ["vitoria", "derrota"]
    asyncio.create_task(_finalizar_ranqueada(sala, res))
    return True

async def _abandonar_salas_ranqueadas_do_uid(uid, ws_atual):
    """Mesma conta reentrando na fila por OUTRA conexao = abandonou
    a partida ranqueada anterior (ex.: conexao caiu meio-aberta e
    o servidor ainda nao viu o disconnect). Finaliza e credita o
    vencedor na hora, em vez de deixar a sala orfa sem pontos."""
    for sala in list(salas.values()):
        if not sala.get("ranqueada") or not sala["iniciou"]:
            continue
        for i in (0, 1):
            if sala["uids"][i] == uid and sala["jogadores"][i] is not ws_atual:
                outro = sala["jogadores"][1 - i]
                if _finalizar_abandono(sala, i) and outro is not None:
                    await enviar(outro, {"tipo": "oponente_saiu"})

async def _encerrar_gracioso():
    """SIGTERM (deploy/restart no Render): credita as ranqueadas em
    andamento antes de morrer — sala em memoria nao pode virar
    partida sem pontos. Quem ja desconectou perde; os dois
    conectados = empate (ninguem abandonou, o servidor caiu)."""
    tarefas = []
    for sala in list(salas.values()):
        _cancelar_bot(sala)
        if not sala.get("ranqueada") or not sala["iniciou"] \
                or sala["encerrada"] or sala.get("ranqueada_creditada") \
                or not _cores_finalizadas(sala):
            _cancelar_cores(sala)
            continue
        sala["ranqueada_creditada"] = True
        sala["encerrada"] = True
        presentes = [j is not None for j in sala["jogadores"]]
        if sala.get("bot"):
            # O lado vazio e o bot, nao abandono: empate pro humano.
            res = ["empate", "empate"]
        elif presentes == [True, False]:
            res = ["vitoria", "derrota"]
        elif presentes == [False, True]:
            res = ["derrota", "vitoria"]
        else:
            res = ["empate", "empate"]
        tarefas.append(_finalizar_ranqueada(sala, res))
    if tarefas:
        await asyncio.wait_for(
            asyncio.gather(*tarefas, return_exceptions=True), 25)

async def _finalizar_ranqueada(sala, resultados):
    """resultados = [resultado_brancas, resultado_pretas]. Calcula
    do historico de capturas do servidor, credita os dois (quem
    abandonou tambem: o credito e por uid, nao precisa estar
    online) e manda o detalhamento pra quem estiver conectado."""
    uids = sala["uids"]
    if len(_pares_ranqueada_hoje) > 10000:  # poda dias velhos
        hoje = _dia_utc(time.time())
        for chave in [c for c in _pares_ranqueada_hoje if c[0] != hoje]:
            del _pares_ranqueada_hoje[chave]
    # Teto por par so vale entre reais (bot nao tem uid e tem o
    # anti-farm proprio, abaixo).
    teto_par = False
    if all(uids):
        chave_par = (_dia_utc(time.time()),) + tuple(sorted(uids))
        partidas_par = _pares_ranqueada_hoje.get(chave_par, 0)
        _pares_ranqueada_hoje[chave_par] = partidas_par + 1
        teto_par = partidas_par >= RANQUEADA_TETO_PAR_DIA
    contra_bot = bool(sala.get("bot"))
    for i in (0, 1):
        if not uids[i]:
            continue  # lado do bot: nada a creditar nem avisar
        detalhe_base = calcular_pontos_ranqueada(
            sala["capturas"][i], sala["capturas"][1 - i], resultados[i])
        # Exibicao sem credito (teto diario/par): teto pelo nivel
        # do perfil do pareamento. Com credito, a transacao
        # recalcula pelo nivel real antes de creditar e devolve o
        # detalhe final (abaixo).
        detalhe = aplicar_teto_patente(
            detalhe_base, indice_patente=(sala["perfis"][i] or {}).get(
                "patente_indice", 0))
        if teto_par:
            credito = {"creditado": False, "motivo": "teto_par_dia",
                       "pontos_antes": None, "pontos_totais": None,
                       "patente_antes": None, "patente_depois": None}
        elif contra_bot and not (await asyncio.to_thread(
                _consumir_credito_bot_ranqueada, uids[i],
                sala["partida_id"]))[0]:
            # Anti-farm: ja creditou o teto diario contra bot.
            # Motivo generico (nao revela que era bot).
            credito = {"creditado": False, "motivo": "teto_diario",
                       "pontos_antes": None, "pontos_totais": None,
                       "patente_antes": None, "patente_depois": None}
        else:
            credito = await asyncio.to_thread(
                creditar_ranqueada, uids[i], sala["partida_id"],
                sala["perfis"][i], resultados[i], detalhe["total"],
                detalhe_base)
            detalhe_credito = credito.pop("detalhe", None)
            if detalhe_credito is not None:
                detalhe = detalhe_credito
        print("ranqueada", sala["partida_id"][:8], resultados[i],
              "total", detalhe["total"], "creditado",
              credito.get("creditado"), credito.get("motivo", ""),
              flush=True)
        ws = sala["jogadores"][i]
        if ws is not None:
            await enviar(ws, {"tipo": "resultado_ranqueada",
                              "partida_id": sala["partida_id"],
                              "cor": "brancas" if i == 0 else "pretas",
                              "oponente": sala["perfis"][1 - i],
                              **detalhe, **credito})
    # Piedade: abandono com partida curta nao incrementa nem
    # reseta (anti-farm de piedade); o resto conta normal.
    if not (sala.get("abandono")
            and len(sala["tabuleiro"].move_stack)
            < ONLINE_MIN_LANCES):
        _agendar_piedade(sala, resultados,
                         sala.get("detalhe_fim", ""))


async def _recompensar(ws, uid, partida_id, origem, resultado, dificuldade="medio"):
    if not uid or ws is None:
        return None
    r = await asyncio.to_thread(creditar, uid, partida_id, origem,
                                resultado, dificuldade)
    await enviar(ws, {"tipo": "recompensa", "origem": origem,
                      "partida_id": partida_id, "resultado": resultado, **r})
    return r


# ================= Sistemas: eventos, missoes, gacha, amigos,
# correio, banimento e painel dev =================
# Protocolo (cliente conta.gd):
# {"tipo":"autenticar","token":..,"nome":..,"genero":..} registra
#   presenca (uid -> conexoes online); resposta
#   {"tipo":"autenticado","ok":bool,"banido":bool,"mensagem":..}.
# {"tipo":"sistema","token":..,"acao":"...","pedido_id":"...",
#  "dados":{...}} -> {"tipo":"sistema_resultado","acao":..,
#  "pedido_id":..,"ok":bool,"motivo":..,"mensagem":..,"dados":{...},
#  "carteira":{...}|null}. Token vazio usa a conta ja autenticada
#  nesta conexao; token presente invalido = sem_login (nunca herda
#  identidade velha). carteira null = cliente mantem o ultimo valor
#  (carteira_publica(None) e None, nunca zeros). Acoes: estado_conta,
#  eventos, evento_coletar, missoes, missao_coletar, heartbeat,
#  gacha_info, gacha_girar, amigos, amigo_pedir, amigo_responder,
#  amigo_remover, amigo_cancelar_pedido, amigo_convidar, amigo_aceitar_convite,
#  amigo_recusar_convite, amigo_cancelar_convite, foto_equipar,
#  pintura_salvar, correio,
#  correio_coletar, correio_coletar_tudo, correio_excluir,
#  correio_ler, preload. preload = pre-carga do lobby numa chamada
#  so: dados={eventos:{categorias,eventos}, missoes:{nivel,xp,
#  tempo_hoje_seg,dia,tempo,niveis}, amigos:{amigos,
#  pedidos_recebidos,pedidos_enviados}, correio:{itens,nao_lidos},
#  gacha:{preco_gratis,preco_paga,pool,soma_chances,compensacao}}
#  (cada um no formato da acao individual) + carteira no envelope.
#  Leituras sistema (estado_conta/eventos/missoes/gacha_info/
#  amigos/correio/preload) rodam concorrentes na conexao e nao
#  esperam mutacao/heartbeat; mutacoes do mesmo uid serializam;
#  respostas podem chegar fora de ordem (pedido_id correlaciona).
#  Banido/sem login/sem service account: ok=false com
#  motivo banido|sem_login|backend_nao_configurado|
#  backend_indisponivel, nunca sucesso fingido. Excecao documentada:
#  gacha_info e eventos sao catalogo publico — sem backend/login
#  respondem ok=true com progresso null (definicoes reais, nenhum
#  progresso inventado); missoes e o resto exigem backend.
# Push pro uid online (conexao de presenca):
# resumo_sistemas{pedidos_recebidos,correio_nao_lidos} logo apos o
# autenticado (assincrono, badge do lobby), amigo_pedido{de_nome},
# amigo_aceito{de_nome} (responder aceitar e auto-aceite mutuo),
# amigo_convite{convite_id,de_nome,expira_em},
# amigo_convite_recusado{para_nome,convite_id,motivo: recusado|
# cancelado|expirado} (para_nome = o outro jogador),
# amigo_partida{codigo,cor,pronta:true,fen,oponente,nome_brancas,
# nome_pretas,genero_brancas,genero_pretas} pros DOIS — a conexao
# de presenca de cada um VIRA a da partida (estado codigo/cor/uid
# gravado nelas, sala comum iniciada) e o cliente abre presenca
# nova; correio_novo{nao_lidos}; banido{mensagem} (extra, so dev).
# Colecoes novas (todas server-only nas regras, cliente nem le):
# progresso/{uid}, pedidos/{uid}/itens/{outro_uid},
# amizades/{uid}/amigos/{outro_uid}, correio/{uid}/itens/{id},
# correio_global/{id}, correio_estado/{uid}/itens/{id},
# banimentos/{uid}, dev_acoes/{id}. Carimbos novos sao epoch (int).
# Painel dev: GET /dev (pagina inline) + API por WebSocket
# {"tipo":"dev","acao":"login|buscar|ajustar_moedas|remover_skin|
# banir|desbanir|deletar|enviar_correio|catalogo","chave":.. (so
# login),"sessao":token,"dados":{...}} ->
# {"tipo":"dev_resultado","acao":..,"ok":..,"motivo":..,"dados":{}}.
# Motivo do WS: o process_request do websockets nao entrega body de
# POST e uma segunda porta HTTP nao existe no Render (so PORT);
# chave vai no corpo da mensagem WS, nunca em URL. Login valida a
# chave (env CHESSLANDS_DEV_CHAVE, hmac.compare_digest, rate-limit
# 5/min por conexao e por IP) e emite token de sessao assinado
# HMAC com a propria chave, expira em 2h, guardado pelo painel em
# sessionStorage. Sem CHESSLANDS_DEV_CHAVE: /dev responde 404
# generico e o login dev responde chave_invalida (nada revela o
# painel). CHESSLANDS_DEV_CAMINHO opcional move o painel pra um
# caminho secreto e torna /dev 404 sempre (ver processar_http).

presenca = {}   # uid -> set de ws de presenca (menu online)
convites = {}   # convite_id -> {de_uid, para_uid, nomes, expira_em}
_dev_login_ip = {}  # ip -> [timestamps de tentativas de login dev]

MENSAGENS_MOTIVO = {
    "banido": "Conta banida.",
    "sem_login": "Entra com a tua conta primeiro.",
    "backend_nao_configurado": "Serviço de contas não configurado no servidor.",
    "backend_indisponivel": "Serviço de contas indisponível, tenta de novo.",
    "conflito": "Conflito de escrita, tenta de novo.",
    "acao_desconhecida": "Ação desconhecida.",
    "dados_invalidos": "Dados inválidos.",
    "nao_encontrado": "Não encontrado.",
    "ja_coletado": "Já coletado.",
    "ja_coletada": "Já coletada.",
    "nao_concluido": "Ainda não concluído.",
    "saldo_insuficiente": "Saldo insuficiente.",
    "moeda_invalida": "Moeda inválida.",
    "ja_amigos": "Vocês já são amigos.",
    "ja_pedido": "Pedido já enviado.",
    "auto_pedido": "Não dá pra adicionar você mesmo.",
    "pedido_inexistente": "Pedido não existe mais.",
    "alvo_offline": "Amigo offline agora.",
    "offline": "Amigo offline agora.",
    "em_partida": "Já está em partida agora.",
    "alvo_indisponivel": "Amigo indisponível agora.",
    "convite_pendente": "Já existe convite pendente entre vocês.",
    "convite_expirado": "Convite expirado.",
    "convite_inexistente": "Convite não existe mais.",
    "nao_e_amigo": "Só dá pra convidar quem é teu amigo.",
    "expirado": "Item expirado.",
    "painel_desativado": "Painel dev desativado (sem CHESSLANDS_DEV_CHAVE).",
    "chave_invalida": "Chave inválida.",
    "sessao_invalida": "Sessão dev inválida ou expirada, entra de novo.",
    "rate_limit": "Muitas tentativas, espera um minuto.",
    "confirmacao_necessaria": "Confirmação necessária.",
    "skin_padrao": "Skin padrão não pode ser removida.",
    "skin_inexistente": "Skin não está no cofre.",
    "foto_invalida": "Essa foto ainda não está disponível.",
    "foto_google_indisponivel":
        "Vincule sua conta ao Google pra usar a foto do Google.",
    "skin_nao_possui": "Você ainda não tem essa skin.",
    "pintura_invalida": "Pintura inválida.",
}

def _sis(ok, motivo="", mensagem="", dados=None, carteira=None,
         pushes=None):
    """Resultado interno de uma acao sistema (sync, em thread)."""
    return {"ok": bool(ok), "motivo": motivo,
            "mensagem": mensagem or MENSAGENS_MOTIVO.get(motivo, ""),
            "dados": dados or {}, "carteira": carteira,
            "pushes": pushes or []}

# --- Firestore generico: leitura, listagem e transacao com retry ---
def _nome_doc(caminho):
    return (f"projects/{PROJETO_FIREBASE}/databases/(default)"
            f"/documents/{caminho}")

def _com_query(caminho, params):
    return caminho + ("&" if "?" in caminho else "?") + params

def _ler_doc(sa, caminho):
    """Dict de campos ou None (404). Erro de backend levanta."""
    status, doc = _fs(sa, "GET", "/" + caminho)
    if status == 200:
        return _ler_campos(doc)
    if status == 404:
        return None
    raise RuntimeError(f"GET {caminho} {status}")

def _listar_docs(sa, colecao, limite=500):
    """[(id, campos)] dos filhos diretos da colecao."""
    status, dados = _fs(sa, "GET",
                        f"/{colecao}?pageSize={int(limite)}")
    if status == 404:
        return []
    if status != 200:
        raise RuntimeError(f"LIST {colecao} {status}")
    saida = []
    for doc in dados.get("documents", []):
        nome = doc.get("name", "")
        saida.append((nome.rsplit("/", 1)[-1], _ler_campos(doc)))
    return saida

def _batch_get_bruto(sa, caminhos, tx=None):
    """{caminho: fields crus|None} via :batchGet (1 chamada pra
    N documentos, dentro da transacao se tx), ou None se o batch
    nao responder no formato esperado — quem chama cai pra GETs
    individuais, entao mock/backend sem batchGet nao quebra."""
    unicos = list(dict.fromkeys(caminhos))
    if not unicos:
        return {}
    if len(unicos) > 200:  # lotes em paralelo (ex.: muitos amigos)
        lotes = [unicos[i:i + 200]
                 for i in range(0, len(unicos), 200)]
        partes = _paralelo([
            (lambda lote=lote: _batch_get_bruto(sa, lote, tx))
            for lote in lotes])
        if any(parte is None for parte in partes):
            return None
        saida = {}
        for parte in partes:
            saida.update(parte)
        return saida
    corpo = {"documents": [_nome_doc(c) for c in unicos]}
    if tx:
        corpo["transaction"] = tx
    try:
        status, dados = _fs(sa, "POST", ":batchGet", corpo)
    except Exception:
        return None
    if status != 200 or not isinstance(dados, list):
        return None
    saida = {}
    for entrada in dados:
        if not isinstance(entrada, dict):
            return None
        if "found" in entrada:
            nome = entrada["found"].get("name", "")
            saida[nome.split("/documents/", 1)[-1]] = \
                entrada["found"].get("fields", {})
        elif "missing" in entrada:
            nome = entrada["missing"]
            saida[nome.split("/documents/", 1)[-1]] = None
        else:
            return None
    return saida if set(saida) == set(unicos) else None

def _ler_varios_bruto(sa, caminhos, tx=None):
    """{caminho: fields crus|None} de varios documentos numa
    chamada so (batchGet), com fallback pra GET individual."""
    saida = _batch_get_bruto(sa, caminhos, tx)
    if saida is not None:
        return saida
    saida = {}
    for caminho in dict.fromkeys(caminhos):
        caminho_get = "/" + caminho
        if tx:
            caminho_get = _com_query(
                caminho_get,
                "transaction=" + urllib.parse.quote(tx))
        status, doc = _fs(sa, "GET", caminho_get)
        if status == 200:
            saida[caminho] = doc.get("fields", {})
        elif status == 404:
            saida[caminho] = None
        else:
            raise RuntimeError(f"GET {caminho} {status}")
    return saida

def _ler_varios(sa, caminhos, tx=None):
    """{caminho: campos|None} — _ler_varios_bruto ja convertido."""
    return {caminho: (_ler_campos({"fields": bruto})
                       if bruto is not None else None)
            for caminho, bruto in
            _ler_varios_bruto(sa, caminhos, tx).items()}

class _AbortarTx(Exception):
    def __init__(self, resultado):
        self.resultado = resultado

def _executar_transacao(sa, funcao, prefetch=(), prefetch_listas=()):
    """funcao(ler, listar, ler_bruto) -> (resultado, writes).
    ler(caminho) -> campos|None; listar(colecao) -> [(id,campos)];
    ler_bruto(caminho) -> fields crus|None (snapshot ranqueada).
    _AbortarTx(resultado) = recusa sem escrever. Commit 409 =
    reler e tentar de novo (3x), padrao das transacoes existentes.
    Leituras tem cache dentro da tentativa (mesmo doc 2x = 1
    chamada) e prefetch/prefetch_listas leem tudo que a funcao vai
    pedir de uma vez: documentos num :batchGet so, em paralelo
    com as listagens — em vez de 1 round trip por documento."""
    for _tentativa in range(3):
        status, dados = _fs(sa, "POST", ":beginTransaction",
                            {"options": {"readWrite": {}}})
        if status != 200:
            raise RuntimeError(f"beginTransaction {status}")
        tx = dados["transaction"]
        q = "transaction=" + urllib.parse.quote(tx)
        cache = {}         # caminho -> fields crus|None
        cache_listas = {}  # colecao -> [(id, campos)]
        def buscar_lista(colecao):
            s_, resp = _fs(sa, "GET", _com_query(
                f"/{colecao}?pageSize=500", q))
            if s_ == 404:
                return []
            if s_ != 200:
                raise RuntimeError(f"LIST {colecao} {s_}")
            return [(d.get("name", "").rsplit("/", 1)[-1],
                     _ler_campos(d))
                    for d in resp.get("documents", [])]
        tarefas = []
        if prefetch:
            tarefas.append(lambda: cache.update(
                _ler_varios_bruto(sa, list(prefetch), tx)))
        for colecao in prefetch_listas:
            tarefas.append(
                lambda c=colecao: cache_listas.__setitem__(
                    c, buscar_lista(c)))
        if tarefas:
            _paralelo(tarefas)
        def ler_bruto(caminho):
            if caminho not in cache:
                s_, doc = _fs(sa, "GET",
                              _com_query("/" + caminho, q))
                if s_ == 200:
                    cache[caminho] = doc.get("fields", {})
                elif s_ == 404:
                    cache[caminho] = None
                else:
                    raise RuntimeError(f"GET {caminho} {s_}")
            return copy.deepcopy(cache[caminho])
        def ler(caminho):
            bruto = ler_bruto(caminho)
            return _ler_campos({"fields": bruto}) \
                if bruto is not None else None
        def listar(colecao):
            if colecao not in cache_listas:
                cache_listas[colecao] = buscar_lista(colecao)
            return copy.deepcopy(cache_listas[colecao])
        try:
            resultado, writes = funcao(ler, listar, ler_bruto)
        except _AbortarTx as e:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return e.resultado
        if not writes:
            _fs(sa, "POST", ":rollback", {"transaction": tx})
            return resultado
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            _invalidar_caches(writes)
            return resultado
    raise RuntimeError("conflito de transacao")

def _write_doc(caminho, campos, criar_apenas=False):
    w = {"update": {"name": _nome_doc(caminho),
                    "fields": _campos(campos)}}
    if criar_apenas:
        w["currentDocument"] = {"exists": False}
    return w

def _write_delete(caminho):
    return {"delete": _nome_doc(caminho)}

def _carimbo(agora):
    return datetime.fromtimestamp(
        agora, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def _write_tx(tx_id, uid, tipo, origem, agora, gratis_delta=0,
              paga_delta=0, xp_delta=0, **extra):
    """Write create-only de transacoes/{tx_id} (historico)."""
    campos = {"uid": uid, "tipo": tipo, "origem": origem,
              "gratis_delta": int(gratis_delta),
              "paga_delta": int(paga_delta),
              "xp_delta": int(xp_delta)}
    campos.update(extra)
    campos_firestore = _campos(campos)
    campos_firestore["criado_em"] = {"timestampValue": _carimbo(agora)}
    return {"update": {"name": _nome_doc(f"transacoes/{tx_id}"),
                       "fields": campos_firestore},
            "currentDocument": {"exists": False}}

def _id_deterministico(*partes):
    return hashlib.sha256(
        ":".join(str(p) for p in partes).encode()).hexdigest()[:40]

def _carteira_base(carteira):
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": "",
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0,
            "versao": 1}
    if carteira:
        nova.update({k: v for k, v in carteira.items()
                     if k != "atualizado_em"})
    for k in ("gratis", "paga", "xp"):
        nova[k] = int(nova.get(k) or 0)
    return nova

def _write_carteira(uid, nova, agora):
    campos = _campos({k: v for k, v in nova.items()
                      if k != "atualizado_em"})
    campos["atualizado_em"] = {"timestampValue": _carimbo(agora)}
    return {"update": {"name": _nome_doc(f"carteiras/{uid}"),
                       "fields": campos}}

def _skin_info(skin_id):
    """{nome,peca,raridade,pack} de skin concedivel ou None.
    Catalogo da loja + pool do gacha; padrao nao e concedivel."""
    if skin_id in {f"padrao_{p}" for p in PECAS}:
        return None
    item = _itens_catalogo_loja().get(skin_id)
    if item:
        return {"nome": item["nome"], "peca": item["peca"],
                "raridade": item["raridade"], "pack": item["pack"]}
    for entrada in GACHA_POOL:
        if entrada["skin_id"] == skin_id:
            return {"nome": entrada.get("nome", skin_id),
                    "peca": entrada["peca"],
                    "raridade": normalizar_raridade(
                        entrada.get("raridade")) or "normal",
                    "pack": entrada.get("pack", "")}
    return None

def _write_conceder_skin(uid, skin_id, agora):
    info = _skin_info(skin_id)
    campos = _campos({"skin_id": skin_id, "raridade": info["raridade"],
                      "peca": info["peca"], "pack": info["pack"],
                      "equipada": False})
    campos["obtida_em"] = {"timestampValue": _carimbo(agora)}
    return {"update": {"name": _nome_doc(
                f"inventarios/{uid}/skins/{skin_id}"),
                "fields": campos},
            "currentDocument": {"exists": False}}

def _perfil_registrado(sa, uid, reserva=None):
    """{nome,genero,provedor} de perfis/{uid}; reserva = estado da
    conexao ({nome,genero,provedor}) quando o perfil nao existe.
    Campos do doc vem de cache TTL (so positivo: perfil recem-
    registrado aparece na hora; escrita em perfis/ invalida)."""
    perfil = _cache_pegar(_cache_perfil_reg, uid)
    if perfil is _CACHE_MISS:
        perfil = _ler_doc(sa, f"perfis/{uid}") or {}
        if perfil:
            _cache_guardar(_cache_perfil_reg, uid, perfil,
                           CACHE_PERFIL_REG_TTL)
    reserva = reserva or {}
    nome = perfil.get("nome_exibicao") or reserva.get("nome") or "Jogador"
    genero = perfil.get("genero") or reserva.get("genero") or "M"
    return {"nome": nome,
            "genero": "F" if str(genero).upper() == "F" else "M",
            "provedor": perfil.get("provedor")
                        or reserva.get("provedor") or ""}

def _resolver_nick(sa, nome):
    """(uid, nome_exibicao, genero) por nomes/{minusculo} ou None.
    Cache so de acerto (nick e imutavel; delecao pelo painel
    invalida): nick recem-registrado resolve na hora."""
    nome = str(nome or "").strip()
    if not NOME_RE.match(nome):
        return None
    achado = _cache_pegar(_cache_nick, nome.lower())
    if achado is not _CACHE_MISS:
        return tuple(achado)
    doc = _ler_doc(sa, f"nomes/{nome.lower()}")
    if not doc or not doc.get("uid"):
        return None
    resultado = (doc["uid"], doc.get("nome_exibicao", nome),
                 "F" if str(doc.get("genero", "M")).upper() == "F"
                 else "M")
    _cache_guardar(_cache_nick, nome.lower(), resultado,
                   CACHE_NICK_TTL)
    return resultado

# --- Banimento ---
def verificar_banimento(uid):
    """Doc de banimento ATIVO ou None. Temporario expirado = None
    (liberado). Sem service account nao da pra saber: None (as
    acoes sistema/dev respondem backend_nao_configurado mesmo
    assim; sala comum anonima continua como antes). Erro de rede
    tambem vira None aqui — quem chama em fluxo de economia ja
    falha fechado no backend; banimento e checado de novo em cada
    acao sistema. Cache TTL curto (25s) invalidado na hora por
    banir/desbanir/deletar do painel: era 1 round trip em TODA
    acao sistema/autenticar/criar/entrar/fila."""
    if not uid:
        return None
    doc = _cache_pegar(_cache_ban, uid)
    if doc is _CACHE_MISS:
        sa = _service_account()
        if sa is None:
            return None
        try:
            doc = _ler_doc(sa, f"banimentos/{uid}")
        except Exception as e:
            print("verificar_banimento falhou:", type(e).__name__, e)
            return None
        _cache_guardar(_cache_ban, uid, doc, CACHE_BAN_TTL)
    if not doc:
        return None
    if doc.get("tipo") == "temporario" \
            and int(doc.get("ate") or 0) <= int(time.time()):
        return None
    return doc

def mensagem_banimento(ban):
    if not ban:
        return ""
    texto = "Conta banida"
    if ban.get("tipo") == "temporario" and ban.get("ate"):
        quando = datetime.fromtimestamp(
            int(ban["ate"]), timezone(timedelta(hours=-3)))
        texto += f" até {quando.strftime('%d/%m/%Y %H:%M')} (BRT)"
    else:
        texto += " permanentemente"
    if ban.get("motivo"):
        texto += f". Motivo: {ban['motivo']}"
    return texto + "."

# --- Presenca / push ---
def _registrar_presenca(ws, estado, uid):
    presenca.setdefault(uid, set()).add(ws)
    estado["presenca"] = True

def _remover_presenca(ws, estado):
    uid = estado.get("uid")
    if uid and uid in presenca:
        presenca[uid].discard(ws)
        if not presenca[uid]:
            del presenca[uid]
    estado["presenca"] = False

def _online(uid):
    return bool(presenca.get(uid))

def _uid_online(uid):
    """Online = presenca OU qualquer conexao viva da conta
    (conexao de partida/fila tambem e estar online)."""
    if not uid:
        return False
    if presenca.get(uid):
        return True
    return any(estado.get("uid") == uid
               for estado in conexoes.values())

def _uid_em_partida(uid):
    """Uid em sala iniciada e nao encerrada, ou com conexao de
    presenca presa a uma sala em andamento."""
    if not uid:
        return False
    for sala in salas.values():
        if sala["iniciou"] and not sala["encerrada"] \
                and uid in sala["uids"]:
            return True
    for ws in presenca.get(uid, ()):
        estado = conexoes.get(ws)
        codigo = estado.get("codigo") if estado else None
        sala = salas.get(codigo) if codigo else None
        if sala is not None and sala["iniciou"] \
                and not sala["encerrada"]:
            return True
    return False

async def _push_uid(uid, dados):
    for ws in list(presenca.get(uid, ())):
        await enviar(ws, dados)

async def _enviar_resumo_sistemas(ws, uid):
    """Push resumo_sistemas{pedidos_recebidos, correio_nao_lidos}
    logo apos o autenticado, sem atrasar o login (tarefa a
    parte). Cliente usa pros badges do lobby; sem backend ou em
    erro, simplesmente nao manda (badge velho, nao inventado)."""
    try:
        resumo = await asyncio.to_thread(_resumo_sistemas_sync, uid)
    except Exception as e:
        print("resumo sistemas falhou:", type(e).__name__, e)
        return
    if resumo is not None:
        await enviar(ws, {"tipo": "resumo_sistemas", **resumo})

async def _despachar_pushes(pushes):
    for tipo_alvo, alvo, dados in pushes or []:
        if tipo_alvo == "uid":
            await _push_uid(alvo, dados)
        else:
            await enviar(alvo, dados)

async def _cancelar_convites_do_uid(uid):
    """Desconectou (sem presenca restante): convites pendentes do
    uid caem e o outro lado e avisado."""
    if not uid or presenca.get(uid):
        return
    for convite_id, convite in list(convites.items()):
        if uid not in (convite["de_uid"], convite["para_uid"]):
            continue
        del convites[convite_id]
        outro = convite["para_uid"] if uid == convite["de_uid"] \
            else convite["de_uid"]
        outro_nome = convite["de_nome"] if uid == convite["de_uid"] \
            else convite["para_nome"]
        await _push_uid(outro, {
            "tipo": "amigo_convite_recusado", "para_nome": outro_nome,
            "convite_id": convite_id, "motivo": "cancelado"})

# --- Eventos ---
CATEGORIAS_EVENTOS = [
    {"id": "base", "nome": "Jogo Base"},
    {"id": "natal", "nome": "Natal"},
    {"id": "novidades", "nome": "Novidades"},
    {"id": "parcerias", "nome": "Parcerias"},
]
# Recompensa: gratis/xp/skins. Skin ja possuida na coleta vira
# compensacao_gratis_por_skin (natal: 250 por skin ja possuida —
# quem tem as duas recebe 500 gratis, quem tem uma recebe a outra
# + 250, quem nao tem nenhuma recebe as duas skins).
EVENTOS = [
    {"id": "bot_facil_3", "categoria": "base",
     "nome": "Aquecendo as peças",
     "descricao": "Vença o bot no fácil 3 vezes.",
     "meta": 3, "ativo": True,
     "recompensa": {"gratis": 300, "xp": 0, "skins": []}},
    {"id": "afogar_rei", "categoria": "base",
     "nome": "Rei sem saída",
     "descricao": "Afogue o rei inimigo (empate por rei afogado) 1 vez.",
     "meta": 1, "ativo": True,
     "recompensa": {"gratis": 0, "xp": 500, "skins": []}},
    {"id": "natal_bot_medio_10", "categoria": "natal",
     "nome": "Espírito de Natal",
     "descricao": "Vença o bot no médio 10 vezes e ganhe a Dama e o Rei de Natal.",
     "meta": 10, "ativo": True,
     "recompensa": {"gratis": 0, "xp": 0,
                    "skins": ["natal_dama", "natal_rei"],
                    "compensacao_gratis_por_skin": 250}},
]
_EVENTOS_POR_ID = {e["id"]: e for e in EVENTOS}

def _premios_estruturados(recompensa):
    """Premios no formato que a UI consome (slots): lista de
    {tipo, quantidade, nome, raridade, skin_id, peca} com nomes
    reais. Sem isso a tela caia em generico/"Sem premio"."""
    recompensa = recompensa or {}
    premios = []
    if int(recompensa.get("gratis") or 0) > 0:
        premios.append({"tipo": "gratis", "nome": "GoldCoins",
                        "raridade": "dourado",
                        "quantidade": int(recompensa["gratis"])})
    if int(recompensa.get("paga") or 0) > 0:
        premios.append({"tipo": "paga", "nome": "ChessCoins",
                        "raridade": "roxo",
                        "quantidade": int(recompensa["paga"])})
    if int(recompensa.get("xp") or 0) > 0:
        premios.append({"tipo": "xp", "nome": "XP",
                        "raridade": "azul",
                        "quantidade": int(recompensa["xp"])})
    for skin_id in recompensa.get("skins") or []:
        info = _skin_info(skin_id) or {}
        premios.append({"tipo": "skin", "skin_id": skin_id,
                        "nome": info.get("nome", skin_id),
                        "peca": info.get("peca", "rei"),
                        "raridade": info.get("raridade", "normal"),
                        "quantidade": 1})
    return premios

def _dados_eventos(progresso):
    """Catalogo com nome/titulo, descricao e premios reais de cada
    evento ativo, e SO categorias que tem evento ativo (categoria
    vazia some da lista ate ganhar conteudo — nada de aba vazia).
    progresso None = catalogo publico sem progresso."""
    eventos = []
    for evento in EVENTOS:
        if not evento["ativo"]:
            continue
        if progresso is None:
            prog, coletado = None, False
        else:
            prog = int(progresso.get(
                f"evento_{evento['id']}_progresso") or 0)
            coletado = bool(progresso.get(
                f"evento_{evento['id']}_coletado"))
        recompensa = evento["recompensa"]
        eventos.append({
            "id": evento["id"], "categoria": evento["categoria"],
            "nome": evento["nome"], "titulo": evento["nome"],
            "descricao": evento["descricao"],
            "meta": evento["meta"], "ativo": evento["ativo"],
            "progresso": prog, "coletado": coletado,
            "coletavel": bool(progresso is not None and not coletado
                              and prog >= evento["meta"]),
            "recompensa": recompensa,
            "premios": _premios_estruturados(recompensa),
            "gratis": int(recompensa.get("gratis") or 0),
            "paga": int(recompensa.get("paga") or 0),
            "xp": int(recompensa.get("xp") or 0),
            "skins": list(recompensa.get("skins") or [])})
    com_conteudo = {e["categoria"] for e in eventos}
    categorias = [dict(c) for c in CATEGORIAS_EVENTOS
                  if c["id"] in com_conteudo]
    return {"categorias": categorias, "eventos": eventos}

def _incrementar_eventos(uid, partida_id, evento_ids):
    """+1 em cada evento, idempotente por (uid, partida, evento):
    transacao deterministica em transacoes/ trava a repeticao.
    Progresso trava na meta. Sync; sem backend nao faz nada."""
    sa = _service_account()
    if sa is None or not uid or not evento_ids:
        return False
    agora = time.time()
    tx_ids = {evento_id: _id_deterministico(
        uid, "evento", partida_id, evento_id)
        for evento_id in evento_ids}
    def funcao(ler, listar, ler_bruto):
        progresso = ler(f"progresso/{uid}") or {}
        writes = []
        novo = dict(progresso)
        for evento_id in evento_ids:
            evento = _EVENTOS_POR_ID.get(evento_id)
            if not evento or not evento["ativo"]:
                continue
            tx_id = tx_ids[evento_id]
            if ler(f"transacoes/{tx_id}") is not None:
                continue  # esta partida ja contou pra este evento
            campo = f"evento_{evento_id}_progresso"
            novo[campo] = min(evento["meta"],
                              int(novo.get(campo) or 0) + 1)
            writes.append(_write_tx(
                tx_id, uid, "evento_progresso", "evento", agora,
                partida_id=partida_id, evento_id=evento_id))
        if not writes:
            return False, []
        novo["uid"] = uid
        writes.append(_write_doc(f"progresso/{uid}", novo))
        return True, writes
    try:
        return _executar_transacao(sa, funcao, prefetch=[
            f"progresso/{uid}"] + [f"transacoes/{t}"
                                   for t in tx_ids.values()])
    except Exception as e:
        print("incrementar_eventos falhou:", type(e).__name__, e)
        return False

def registrar_eventos_bot(uid, partida_id, resultado, dificuldade,
                          detalhe_resultado=""):
    """Hook do relato de bot (so apos credito aceito: minimos,
    teto e cooldown anti-farm ja valeram)."""
    ids = []
    if resultado == "vitoria" and dificuldade == "facil":
        ids.append("bot_facil_3")
    if resultado == "vitoria" and dificuldade == "medio":
        ids.append("natal_bot_medio_10")
    if resultado == "empate" and detalhe_resultado == "afogamento":
        ids.append("afogar_rei")
    return _incrementar_eventos(uid, partida_id, ids)

def registrar_afogamento_online(uid, partida_id):
    """Hook do lance online: quem moveu afogou o rei inimigo."""
    return _incrementar_eventos(uid, partida_id, ["afogar_rei"])

def _coletar_evento(sa, uid, evento_id):
    evento = _EVENTOS_POR_ID.get(str(evento_id or ""))
    if not evento:
        return _sis(False, "nao_encontrado", "Evento não encontrado.")
    agora = time.time()
    recompensa = evento["recompensa"]
    tx_id = _id_deterministico(uid, "evento_coleta", evento["id"])
    def funcao(ler, listar, ler_bruto):
        carteira = ler(f"carteiras/{uid}")
        progresso = ler(f"progresso/{uid}") or {}
        if ler(f"transacoes/{tx_id}") is not None or progresso.get(
                f"evento_{evento['id']}_coletado"):
            raise _AbortarTx(_sis(False, "ja_coletado",
                                  carteira=carteira_publica(carteira)))
        prog = int(progresso.get(
            f"evento_{evento['id']}_progresso") or 0)
        if prog < evento["meta"]:
            raise _AbortarTx(_sis(
                False, "nao_concluido",
                dados={"progresso": prog, "meta": evento["meta"]},
                carteira=carteira_publica(carteira)))
        inventario = listar(f"inventarios/{uid}/skins")
        tem = {doc_id for doc_id, _ in inventario}
        nova = _carteira_base(carteira)
        gratis = int(recompensa.get("gratis") or 0)
        xp = int(recompensa.get("xp") or 0)
        concedidas, compensadas = [], []
        writes = []
        for skin_id in recompensa.get("skins", []):
            if skin_id in tem:
                compensadas.append(skin_id)
                gratis += int(recompensa.get(
                    "compensacao_gratis_por_skin") or 0)
            elif _skin_info(skin_id):
                concedidas.append(skin_id)
                writes.append(_write_conceder_skin(uid, skin_id, agora))
        nova["gratis"] += gratis
        nova["xp"] += xp
        novo_progresso = dict(progresso, uid=uid)
        novo_progresso[f"evento_{evento['id']}_coletado"] = True
        writes.append(_write_doc(f"progresso/{uid}", novo_progresso))
        writes.append(_write_carteira(uid, nova, agora))
        writes += _writes_padrao(
            uid, [campos for _, campos in inventario], agora)
        snapshot = _write_snapshot_ranqueada(
            uid, ler_bruto(f"ranqueada/{uid}"), nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        writes.append(_write_tx(
            tx_id, uid, "evento_coleta", "evento", agora,
            gratis_delta=gratis, xp_delta=xp, evento_id=evento["id"],
            skins_concedidas=",".join(concedidas),
            skins_compensadas=",".join(compensadas)))
        return _sis(True, dados={
            "evento_id": evento["id"], "gratis_delta": gratis,
            "xp_delta": xp, "skins_concedidas": concedidas,
            "skins_compensadas": compensadas},
            carteira=carteira_publica(nova)), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"carteiras/{uid}", f"progresso/{uid}",
        f"transacoes/{tx_id}", f"ranqueada/{uid}"],
        prefetch_listas=[f"inventarios/{uid}/skins"])

# --- Missoes: tempo diario (BRT) e recompensa por level ---
MISSOES_TEMPO = [
    {"id": "tempo_3", "meta_seg": 180, "recompensa_xp": 50,
     "nome": "Aquecimento diário",
     "descricao": "Jogue 3 minutos hoje."},
    {"id": "tempo_6", "meta_seg": 360, "recompensa_xp": 100,
     "nome": "Ritmo de partida",
     "descricao": "Jogue 6 minutos hoje."},
    {"id": "tempo_10", "meta_seg": 600, "recompensa_xp": 200,
     "nome": "Maratona do reino",
     "descricao": "Jogue 10 minutos hoje."},
]
HEARTBEAT_TETO_SEG = 90  # maximo acumulado por heartbeat

def _dia_brt(agora):
    return datetime.fromtimestamp(
        agora, timezone(timedelta(hours=-3))).strftime("%Y-%m-%d")

def _recompensa_nivel(nivel):
    """(gratis, paga) do level N: 100 + 50*(N-1) gratis; a cada
    10 levels tambem 1 paga (10, 20, ...)."""
    return 100 + 50 * (int(nivel) - 1), 1 if int(nivel) % 10 == 0 else 0

def _dados_missoes(progresso, carteira, agora):
    progresso = progresso or {}
    xp = int((carteira or {}).get("xp") or 0)
    nivel = nivel_de_xp(xp)
    dia = _dia_brt(agora)
    tempo_hoje = int(progresso.get("tempo_seg") or 0) \
        if progresso.get("tempo_dia") == dia else 0
    tempo = []
    for missao in MISSOES_TEMPO:
        coletada = progresso.get(
            f"missao_{missao['id']}_coletada_dia") == dia
        recompensa = {"gratis": 0, "paga": 0,
                      "xp": missao["recompensa_xp"], "skins": []}
        tempo.append({
            "id": missao["id"], "meta_seg": missao["meta_seg"],
            "nome": missao["nome"], "titulo": missao["nome"],
            "descricao": missao["descricao"],
            "recompensa_xp": missao["recompensa_xp"],
            "recompensa": recompensa,
            "premios": _premios_estruturados(recompensa),
            "xp": missao["recompensa_xp"],
            "progresso_seg": min(tempo_hoje, missao["meta_seg"]),
            "coletada": coletada,
            "coletavel": not coletada
                         and tempo_hoje >= missao["meta_seg"]})
    # Janela de levels: todos os coletaveis nao coletados (ate 200,
    # os menores primeiro) + vizinhanca do level atual.
    coletaveis = [n for n in range(1, nivel + 1)
                  if not progresso.get(f"nivel_{n}_coletado")]
    janela = set(coletaveis[:200])
    janela.update(range(max(1, nivel - 5),
                        min(NIVEL_MAXIMO, nivel + 3) + 1))
    niveis = []
    for n in sorted(janela):
        gratis, paga = _recompensa_nivel(n)
        coletada = bool(progresso.get(f"nivel_{n}_coletado"))
        recompensa = {"gratis": gratis, "paga": paga,
                      "xp": 0, "skins": []}
        niveis.append({
            "id": f"nivel_{n}", "nivel": n,
            "nome": f"Recompensa do nível {n}",
            "titulo": f"Recompensa do nível {n}",
            "descricao": f"Alcance o nível {n} pra coletar.",
            "gratis": gratis, "paga": paga, "xp": 0, "skins": [],
            "recompensa": recompensa,
            "premios": _premios_estruturados(recompensa),
            "coletada": coletada,
            "coletavel": not coletada and nivel >= n})
    return {"nivel": nivel, "xp": xp, "tempo_hoje_seg": tempo_hoje,
            "dia": dia, "tempo": tempo, "niveis": niveis}

def _heartbeat(sa, uid, em_partida):
    """Acumula tempo jogado do dia (BRT): entre heartbeats conta
    min(elapsed, 90s) se o heartbeat anterior dizia em_partida.
    Heartbeat de lobby repetido (em_partida False de novo, mesmo
    dia) nao muda nada no doc: responde da memoria, 0 chamadas.
    Transicao ou em_partida grava na transacao (begin+batch+
    commit), como antes."""
    agora = time.time()
    dia = _dia_brt(agora)
    with _cache_lock:
        hb = _cache_heartbeat.get(uid)
        if hb and not em_partida and not hb["em_partida"] \
                and hb["dia"] == dia \
                and time.monotonic() < hb["exp"]:
            hb["em"] = int(agora)
            return _sis(True, dados={
                "tempo_hoje_seg": hb["tempo"], "dia": dia})
    def funcao(ler, listar, ler_bruto):
        progresso = dict(ler(f"progresso/{uid}") or {}, uid=uid)
        tempo = int(progresso.get("tempo_seg") or 0) \
            if progresso.get("tempo_dia") == dia else 0
        anterior = int(progresso.get("heartbeat_em") or 0)
        if anterior and progresso.get("heartbeat_em_partida"):
            tempo += max(0, min(int(agora) - anterior,
                                HEARTBEAT_TETO_SEG))
        tempo = min(tempo, 86400)
        progresso.update(tempo_dia=dia, tempo_seg=tempo,
                         heartbeat_em=int(agora),
                         heartbeat_em_partida=bool(em_partida))
        return _sis(True, dados={"tempo_hoje_seg": tempo,
                                 "dia": dia}), \
            [_write_doc(f"progresso/{uid}", progresso)]
    resultado = _executar_transacao(
        sa, funcao, prefetch=[f"progresso/{uid}"])
    with _cache_lock:
        _cache_heartbeat[uid] = {
            "dia": dia,
            "tempo": resultado["dados"]["tempo_hoje_seg"],
            "em": int(agora), "em_partida": bool(em_partida),
            "exp": time.monotonic() + CACHE_HEARTBEAT_TTL}
    return resultado

def _coletar_missao(sa, uid, missao_id):
    missao_id = str(missao_id or "")
    agora = time.time()
    dia = _dia_brt(agora)
    missao_tempo = next((m for m in MISSOES_TEMPO
                         if m["id"] == missao_id), None)
    nivel_alvo = None
    m = re.match(r"^nivel_(\d{1,3})$", missao_id)
    if m:
        nivel_alvo = int(m.group(1))
        if not 1 <= nivel_alvo <= NIVEL_MAXIMO:
            nivel_alvo = None
    if not missao_tempo and nivel_alvo is None:
        return _sis(False, "nao_encontrado", "Missão não encontrada.")
    tx_id = _id_deterministico(
        uid, "missao", missao_id, dia) if missao_tempo else \
        _id_deterministico(uid, "missao", missao_id)
    def funcao(ler, listar, ler_bruto):
        carteira = ler(f"carteiras/{uid}")
        progresso = dict(ler(f"progresso/{uid}") or {}, uid=uid)
        nova = _carteira_base(carteira)
        gratis = paga = xp = 0
        if missao_tempo:
            if ler(f"transacoes/{tx_id}") is not None or progresso.get(
                    f"missao_{missao_id}_coletada_dia") == dia:
                raise _AbortarTx(_sis(
                    False, "ja_coletada",
                    carteira=carteira_publica(carteira)))
            tempo = int(progresso.get("tempo_seg") or 0) \
                if progresso.get("tempo_dia") == dia else 0
            if tempo < missao_tempo["meta_seg"]:
                raise _AbortarTx(_sis(
                    False, "nao_concluido",
                    dados={"progresso_seg": tempo,
                           "meta_seg": missao_tempo["meta_seg"]},
                    carteira=carteira_publica(carteira)))
            xp = missao_tempo["recompensa_xp"]
            progresso[f"missao_{missao_id}_coletada_dia"] = dia
        else:
            if ler(f"transacoes/{tx_id}") is not None or progresso.get(
                    f"nivel_{nivel_alvo}_coletado"):
                raise _AbortarTx(_sis(
                    False, "ja_coletada",
                    carteira=carteira_publica(carteira)))
            if nivel_de_xp(nova["xp"]) < nivel_alvo:
                raise _AbortarTx(_sis(
                    False, "nao_concluido",
                    dados={"nivel": nivel_de_xp(nova["xp"]),
                           "nivel_alvo": nivel_alvo},
                    carteira=carteira_publica(carteira)))
            gratis, paga = _recompensa_nivel(nivel_alvo)
            progresso[f"nivel_{nivel_alvo}_coletado"] = True
        nova["gratis"] += gratis
        nova["paga"] += paga
        nova["xp"] += xp
        writes = [_write_doc(f"progresso/{uid}", progresso),
                  _write_carteira(uid, nova, agora),
                  _write_tx(tx_id, uid, "missao_coleta", "missao",
                            agora, gratis_delta=gratis,
                            paga_delta=paga, xp_delta=xp,
                            missao_id=missao_id)]
        snapshot = _write_snapshot_ranqueada(
            uid, ler_bruto(f"ranqueada/{uid}"), nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        return _sis(True, dados={
            "missao_id": missao_id, "gratis_delta": gratis,
            "paga_delta": paga, "xp_delta": xp},
            carteira=carteira_publica(nova)), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"carteiras/{uid}", f"progresso/{uid}",
        f"transacoes/{tx_id}", f"ranqueada/{uid}"])


# --- Gacha ---
# Preco por giro: 100 gratis OU 10 paga (debita SO a moeda
# escolhida, sem conversao). Tabela EXATA do dono (soma 100):
#   Dama de Natal 5% | Rei de Natal 5% | 3 ChessCoins (paga) 5% |
#   10 gratis 32% | 25 gratis 20% | 35 gratis 15% |
#   50 gratis 10% | 100 gratis 8%.
# Premio de moeda credita na moeda sorteada; skin nova entra no
# cofre, duplicata vira compensacao em gratis pela raridade
# (existente). giro_id idempotente. GACHA_POOL segue como catalogo
# das skins concediveis (nome/peca/raridade pra _skin_info); a
# tabela de premios e GACHA_TABELA — skin nova so entra no gacha
# com linha explicita aqui (chance e decisao de economia, nao
# efeito colateral de entrar na loja).
GACHA_PRECO_GRATIS = 100
GACHA_PRECO_PAGA = 10
GACHA_COMPENSACAO = {"normal": 25, "verde": 50, "azul": 100,
                     "roxo": 200, "dourado": 250, "vermelho": 500}
GACHA_POOL = [
    {"skin_id": "natal_dama", "nome": "Dama de Natal",
     "peca": "dama", "raridade": "dourado", "pack": "natal",
     "ativo": True},
    {"skin_id": "natal_rei", "nome": "Rei de Natal",
     "peca": "rei", "raridade": "dourado", "pack": "natal",
     "ativo": True},
]
# tipo: skin | gratis | paga. chance = peso (soma 100).
GACHA_TABELA = [
    {"tipo": "skin", "skin_id": "natal_dama", "quantidade": 1,
     "chance": 5},
    {"tipo": "skin", "skin_id": "natal_rei", "quantidade": 1,
     "chance": 5},
    {"tipo": "paga", "nome": "3 ChessCoins", "quantidade": 3,
     "raridade": "dourado", "chance": 5},
    {"tipo": "gratis", "nome": "10 GoldCoins", "quantidade": 10,
     "raridade": "normal", "chance": 32},
    {"tipo": "gratis", "nome": "25 GoldCoins", "quantidade": 25,
     "raridade": "normal", "chance": 20},
    {"tipo": "gratis", "nome": "35 GoldCoins", "quantidade": 35,
     "raridade": "verde", "chance": 15},
    {"tipo": "gratis", "nome": "50 GoldCoins", "quantidade": 50,
     "raridade": "azul", "chance": 10},
    {"tipo": "gratis", "nome": "100 GoldCoins", "quantidade": 100,
     "raridade": "roxo", "chance": 8},
]
GIRO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")

def _pool_gacha():
    """Tabela publica completa: [{tipo, skin_id?, nome, raridade,
    quantidade, chance, chance_pct, peso, peca?, pack?}] com
    soma de chances = 100. Nome/peca/raridade da skin vem do
    catalogo da loja (fonte da verdade) com fallback no pool."""
    catalogo = _itens_catalogo_loja()
    skins = {e["skin_id"]: e for e in GACHA_POOL
             if e.get("ativo", True) is True}
    saida = []
    for linha in GACHA_TABELA:
        item = {"tipo": linha["tipo"],
                "quantidade": int(linha["quantidade"]),
                "chance": int(linha["chance"]),
                "chance_pct": float(linha["chance"]),
                "peso": int(linha["chance"])}
        if linha["tipo"] == "skin":
            sid = linha["skin_id"]
            base = skins.get(sid, {})
            loja = catalogo.get(sid, {})
            item.update(
                skin_id=sid,
                nome=loja.get("nome") or base.get("nome", sid),
                peca=loja.get("peca") or base.get("peca", ""),
                raridade=normalizar_raridade(
                    base.get("raridade") or loja.get("raridade"))
                    or "normal",
                pack=loja.get("pack") or base.get("pack", ""))
        else:
            item.update(nome=linha["nome"],
                        raridade=linha["raridade"])
        saida.append(item)
    return saida

def _dados_gacha_info():
    pool = _pool_gacha()
    return {"preco_gratis": GACHA_PRECO_GRATIS,
            "preco_paga": GACHA_PRECO_PAGA,
            "pool": pool,
            "soma_chances": sum(e["chance"] for e in pool),
            "compensacao": dict(GACHA_COMPENSACAO)}

def _sortear_gacha(pool):
    """Sorteio no servidor com secrets, proporcional ao peso
    (chance). Pool da tabela soma 100."""
    total = sum(int(e.get("peso", e.get("chance", 0))) for e in pool)
    if total <= 0:
        return None
    sorteio = secrets.randbelow(total)
    acumulado = 0
    for entrada in pool:
        acumulado += int(entrada.get("peso", entrada.get("chance", 0)))
        if sorteio < acumulado:
            return entrada
    return pool[-1]

def _girar_gacha(sa, uid, moeda, giro_id):
    """giro_id idempotente: repetir o mesmo giro_id devolve o
    mesmo resultado (guardado na transacao) sem debitar de novo.
    Saldo insuficiente nao grava nada — o mesmo giro_id pode ser
    tentado de novo depois de recarregar. Debita so a moeda
    escolhida; premio de moeda credita na moeda sorteada."""
    if moeda not in ("gratis", "paga"):
        return _sis(False, "moeda_invalida")
    if not GIRO_ID_RE.match(str(giro_id or "")):
        return _sis(False, "dados_invalidos",
                    "giro_id invalido (8-64 caracteres).")
    pool = _pool_gacha()
    if not pool:
        return _sis(False, "backend_indisponivel",
                    "Gacha indisponivel agora.")
    preco = GACHA_PRECO_GRATIS if moeda == "gratis" else GACHA_PRECO_PAGA
    agora = time.time()
    tx_id = _id_deterministico(uid, "gacha", giro_id)
    def funcao(ler, listar, ler_bruto):
        carteira = ler(f"carteiras/{uid}")
        tx = ler(f"transacoes/{tx_id}")
        if tx is not None and tx.get("resultado_json"):
            dados = json.loads(tx["resultado_json"])
            dados["repetido"] = True
            return _sis(True, dados=dados,
                        carteira=carteira_publica(carteira)), []
        nova = _carteira_base(carteira)
        if nova[moeda] < preco:
            raise _AbortarTx(_sis(
                False, "saldo_insuficiente",
                dados={"moeda": moeda, "preco": preco},
                carteira=carteira_publica(carteira)))
        entrada = _sortear_gacha(pool)
        inventario = listar(f"inventarios/{uid}/skins")
        tem = {doc_id for doc_id, _ in inventario}
        tipo_premio = entrada["tipo"]
        quantidade = int(entrada.get("quantidade") or 0)
        duplicata = tipo_premio == "skin" \
            and entrada["skin_id"] in tem
        compensacao = GACHA_COMPENSACAO.get(
            entrada["raridade"], 0) if duplicata else 0
        nova[moeda] -= preco
        premio_gratis = premio_paga = 0
        if tipo_premio == "gratis":
            premio_gratis = quantidade
            nova["gratis"] += quantidade
        elif tipo_premio == "paga":
            premio_paga = quantidade
            nova["paga"] += quantidade
        nova["gratis"] += compensacao
        gratis_delta = premio_gratis + compensacao \
            - (preco if moeda == "gratis" else 0)
        paga_delta = premio_paga - (preco if moeda == "paga" else 0)
        dados = {"giro_id": giro_id, "moeda": moeda, "custo": preco,
                 "tipo": tipo_premio, "premio_tipo": tipo_premio,
                 "quantidade": quantidade,
                 "moeda_premio": tipo_premio
                 if tipo_premio in ("gratis", "paga") else "",
                 "skin_id": entrada.get("skin_id", ""),
                 "nome": entrada["nome"],
                 "peca": entrada.get("peca", ""),
                 "raridade": entrada["raridade"],
                 "chance": entrada.get("chance"),
                 "duplicata": duplicata,
                 "compensacao_gratis": compensacao,
                 "gratis_delta": gratis_delta,
                 "paga_delta": paga_delta,
                 "repetido": False}
        writes = [_write_carteira(uid, nova, agora),
                  _write_tx(tx_id, uid, "gacha_giro", "gacha", agora,
                            gratis_delta=gratis_delta,
                            paga_delta=paga_delta,
                            skin_id=entrada.get("skin_id", ""),
                            premio_tipo=tipo_premio,
                            quantidade=quantidade,
                            giro_id=giro_id, moeda=moeda,
                            resultado_json=json.dumps(dados))]
        if tipo_premio == "skin" and not duplicata:
            writes.append(_write_conceder_skin(
                uid, entrada["skin_id"], agora))
        writes += _writes_padrao(
            uid, [campos for _, campos in inventario], agora)
        return _sis(True, dados=dados,
                    carteira=carteira_publica(nova)), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"carteiras/{uid}", f"transacoes/{tx_id}"],
        prefetch_listas=[f"inventarios/{uid}/skins"])

# --- Amigos (pedidos/amizades no Firestore; convite em memoria) ---
def _listas_amigos(sa, uid):
    """(amigos crus, pedidos crus) de amizades/pedidos: listas em
    paralelo e cache TTL invalidado por qualquer escrita em
    amizades/{uid}/ ou pedidos/{uid}/ (pedir/responder/remover/
    deletar). Online/em_partida e nivel/patente NAO vem daqui:
    sao calculados frescos em _dados_amigos."""
    listas = _cache_pegar(_cache_amigos, uid)
    if listas is not _CACHE_MISS:
        return listas
    amigos, pedidos = _paralelo([
        lambda: _listar_docs(sa, f"amizades/{uid}/amigos"),
        lambda: _listar_docs(sa, f"pedidos/{uid}/itens")])
    _cache_guardar(_cache_amigos, uid, (amigos, pedidos),
                   CACHE_AMIGOS_TTL)
    return amigos, pedidos

def _xp_pontos_lote(sa, uids):
    """{uid: (xp, pontos)} de varios jogadores: cache de perfil
    publico pros que tem, UM batchGet (carteiras+ranqueadas de
    todos) pros demais. Era 2 leituras sequenciais POR amigo."""
    saida = {}
    faltam = []
    for outro_uid in dict.fromkeys(uids):
        dados = _cache_pegar(_cache_perfil_pub, outro_uid)
        if dados is _CACHE_MISS:
            faltam.append(outro_uid)
        else:
            saida[outro_uid] = (dados["xp"], dados["pontos"])
    if faltam:
        caminhos = []
        for outro_uid in faltam:
            caminhos += [f"carteiras/{outro_uid}",
                         f"ranqueada/{outro_uid}"]
        docs = _ler_varios(sa, caminhos)
        for outro_uid in faltam:
            xp = int((docs[f"carteiras/{outro_uid}"] or {}).get(
                "xp") or 0)
            pontos = int((docs[f"ranqueada/{outro_uid}"] or {}).get(
                "pontos") or 0)
            saida[outro_uid] = (xp, pontos)
            anterior = _cache_pegar(_cache_perfil_pub, outro_uid)
            _cache_guardar(_cache_perfil_pub, outro_uid,
                           {"xp": xp, "pontos": pontos,
                            "skins": None,
                            "foto": (anterior.get("foto")
                                     if anterior is not _CACHE_MISS
                                     else None),
                            "pintura": (anterior.get("pintura")
                                        if anterior is not _CACHE_MISS
                                        else None)},
                           CACHE_PERFIL_PUB_TTL)
    return saida

def _dados_amigos(sa, uid, listas=None):
    """Amigos e pedidos com nivel/patente/online/em_partida
    (perfil publico do servidor; presenca/partida em memoria)."""
    amigos_crus, pedidos_crus = listas or _listas_amigos(sa, uid)
    xp_pontos = _xp_pontos_lote(
        sa, [u for u, _ in amigos_crus + pedidos_crus])
    fotos = _resolver_fotos_lote(
        sa, [u for u, _ in amigos_crus + pedidos_crus])
    pinturas = _pinturas_lote(
        sa, [u for u, _ in amigos_crus + pedidos_crus])
    def item(outro_uid, campos, extra):
        xp, pontos = xp_pontos.get(outro_uid, (0, 0))
        patente = patente_de_pontos(
            pontos, campos.get("genero", "M"))
        dados = {"nome": campos.get("nome", ""),
                 "genero": campos.get("genero", "M"),
                 "nivel": nivel_de_xp(xp),
                 "patente": patente["nome"],
                 "patente_rotulo": patente["rotulo"],
                 "patente_indice": patente["indice"],
                 "online": _uid_online(outro_uid),
                 "em_partida": _uid_em_partida(outro_uid),
                 "foto": fotos.get(outro_uid, _foto_padrao()),
                 "pintura": pinturas.get(outro_uid,
                                         _pintura_padrao()),
                 "presets": list(pinturas.get(
                     outro_uid, _pintura_padrao())["presets"])}
        dados.update(extra)
        return dados
    amigos = [item(outro_uid, campos,
                   {"desde": int(campos.get("desde") or 0)})
              for outro_uid, campos in amigos_crus]
    recebidos, enviados = [], []
    for outro_uid, campos in pedidos_crus:
        entrada = item(outro_uid, campos, {
            "criado_em": int(campos.get("criado_em") or 0)})
        if campos.get("direcao") == "recebida":
            recebidos.append(entrada)
        else:
            enviados.append(entrada)
    amigos.sort(key=lambda a: a["nome"].lower())
    return {"amigos": amigos, "pedidos_recebidos": recebidos,
            "pedidos_enviados": enviados}

def _writes_amizade(uid, outro_uid, meu_perfil, outro_nome,
                    outro_genero, agora):
    """Os dois lados da amizade + apaga os pedidos dos dois lados."""
    return [
        _write_doc(f"amizades/{uid}/amigos/{outro_uid}",
                   {"nome": outro_nome, "genero": outro_genero,
                    "desde": int(agora)}),
        _write_doc(f"amizades/{outro_uid}/amigos/{uid}",
                   {"nome": meu_perfil["nome"],
                    "genero": meu_perfil["genero"],
                    "desde": int(agora)}),
        _write_delete(f"pedidos/{uid}/itens/{outro_uid}"),
        _write_delete(f"pedidos/{outro_uid}/itens/{uid}")]

def _amigo_pedir(sa, uid, meu_perfil, nome_alvo):
    alvo = _resolver_nick(sa, nome_alvo)
    if not alvo:
        return _sis(False, "nao_encontrado",
                    "Jogador não encontrado com esse nome.")
    outro_uid, outro_nome, outro_genero = alvo
    if outro_uid == uid:
        return _sis(False, "auto_pedido")
    minha_foto = _foto_do_uid(sa, uid)
    agora = time.time()
    def funcao(ler, listar, ler_bruto):
        if ler(f"amizades/{uid}/amigos/{outro_uid}") is not None:
            raise _AbortarTx(_sis(False, "ja_amigos"))
        meu_pedido = ler(f"pedidos/{uid}/itens/{outro_uid}")
        if meu_pedido is not None:
            if meu_pedido.get("direcao") == "recebida":
                # Pedido inverso pendente: pedir de volta = aceitar.
                # Push amigo_aceito pro outro: ele fica sabendo na
                # hora, sem reabrir a tela de amigos.
                return _sis(True, dados={
                    "nome": outro_nome, "aceito_automatico": True},
                    pushes=[("uid", outro_uid, {
                        "tipo": "amigo_aceito",
                        "de_nome": meu_perfil["nome"],
                        "de_genero": meu_perfil["genero"],
                        "de_foto": minha_foto})]), \
                    _writes_amizade(uid, outro_uid, meu_perfil,
                                    outro_nome, outro_genero, agora)
            raise _AbortarTx(_sis(False, "ja_pedido"))
        writes = [
            _write_doc(f"pedidos/{uid}/itens/{outro_uid}",
                       {"direcao": "enviada", "nome": outro_nome,
                        "genero": outro_genero,
                        "criado_em": int(agora)}),
            _write_doc(f"pedidos/{outro_uid}/itens/{uid}",
                       {"direcao": "recebida",
                        "nome": meu_perfil["nome"],
                        "genero": meu_perfil["genero"],
                        "criado_em": int(agora)})]
        return _sis(True, dados={"nome": outro_nome,
                                 "aceito_automatico": False},
                    pushes=[("uid", outro_uid, {
                        "tipo": "amigo_pedido",
                        "de_nome": meu_perfil["nome"],
                        "de_genero": meu_perfil["genero"],
                        "de_foto": minha_foto})]), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"amizades/{uid}/amigos/{outro_uid}",
        f"pedidos/{uid}/itens/{outro_uid}"])

def _amigo_responder(sa, uid, meu_perfil, nome_alvo, aceitar):
    alvo = _resolver_nick(sa, nome_alvo)
    if not alvo:
        return _sis(False, "nao_encontrado",
                    "Jogador não encontrado com esse nome.")
    outro_uid, outro_nome, outro_genero = alvo
    minha_foto = _foto_do_uid(sa, uid)
    agora = time.time()
    def funcao(ler, listar, ler_bruto):
        pedido = ler(f"pedidos/{uid}/itens/{outro_uid}")
        if pedido is None or pedido.get("direcao") != "recebida":
            raise _AbortarTx(_sis(False, "pedido_inexistente"))
        if aceitar:
            return _sis(True, dados={"nome": outro_nome,
                                     "aceito": True},
                        pushes=[("uid", outro_uid, {
                            "tipo": "amigo_aceito",
                            "de_nome": meu_perfil["nome"],
                            "de_genero": meu_perfil["genero"],
                            "de_foto": minha_foto})]), \
                _writes_amizade(uid, outro_uid, meu_perfil,
                                outro_nome, outro_genero, agora)
        writes = [_write_delete(f"pedidos/{uid}/itens/{outro_uid}"),
                  _write_delete(f"pedidos/{outro_uid}/itens/{uid}")]
        return _sis(True, dados={"nome": outro_nome,
                                 "aceito": False}), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"pedidos/{uid}/itens/{outro_uid}"])

def _amigo_cancelar_pedido(sa, uid, nome_alvo):
    """Cancela pedido ENVIADO por mim (apaga os dois lados)."""
    alvo = _resolver_nick(sa, nome_alvo)
    if not alvo:
        return _sis(False, "nao_encontrado",
                    "Jogador não encontrado com esse nome.")
    outro_uid, outro_nome, _genero = alvo
    def funcao(ler, listar, ler_bruto):
        pedido = ler(f"pedidos/{uid}/itens/{outro_uid}")
        if pedido is None or pedido.get("direcao") != "enviada":
            raise _AbortarTx(_sis(False, "pedido_inexistente"))
        writes = [_write_delete(f"pedidos/{uid}/itens/{outro_uid}"),
                  _write_delete(f"pedidos/{outro_uid}/itens/{uid}")]
        return _sis(True, dados={"nome": outro_nome,
                                 "cancelado": True}), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"pedidos/{uid}/itens/{outro_uid}"])

def _amigo_remover(sa, uid, nome_alvo):
    alvo = _resolver_nick(sa, nome_alvo)
    if not alvo:
        return _sis(False, "nao_encontrado",
                    "Jogador não encontrado com esse nome.")
    outro_uid, outro_nome, _genero = alvo
    def funcao(ler, listar, ler_bruto):
        if ler(f"amizades/{uid}/amigos/{outro_uid}") is None:
            raise _AbortarTx(_sis(False, "nao_e_amigo",
                                  "Vocês não são amigos."))
        writes = [
            _write_delete(f"amizades/{uid}/amigos/{outro_uid}"),
            _write_delete(f"amizades/{outro_uid}/amigos/{uid}"),
            _write_delete(f"pedidos/{uid}/itens/{outro_uid}"),
            _write_delete(f"pedidos/{outro_uid}/itens/{uid}")]
        return _sis(True, dados={"nome": outro_nome}), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"amizades/{uid}/amigos/{outro_uid}"])

# --- Correio (Email + Sistema; individual + broadcast global) ---
CORREIO_VALIDADE_SEG = 30 * 86400
CORREIO_LISTA_MAX = 50

def _anexos_publicos(anexos):
    anexos = anexos if isinstance(anexos, dict) else {}
    return {"gratis": int(anexos.get("gratis") or 0),
            "paga": int(anexos.get("paga") or 0),
            "xp": int(anexos.get("xp") or 0),
            "skins": [str(s) for s in anexos.get("skins") or []]}

def _tem_anexo(anexos):
    return bool(anexos["gratis"] or anexos["paga"] or anexos["xp"]
                or anexos["skins"])

def _item_correio_publico(item_id, campos, estado=None, global_=False):
    anexos = _anexos_publicos(campos.get("anexos"))
    estado = estado or {}
    return {"id": item_id,
            "categoria": campos.get("categoria", "sistema"),
            "titulo": campos.get("titulo", ""),
            "texto": campos.get("texto", ""),
            "anexos": anexos,
            "criado_em": int(campos.get("criado_em") or 0),
            "expira_em": int(campos.get("expira_em") or 0),
            "lido": bool(estado.get("lido", campos.get("lido"))),
            "coletado": bool(estado.get("coletado",
                                         campos.get("coletado"))),
            "tem_anexo": _tem_anexo(anexos),
            "global": bool(global_)}

def _listar_correio(sa, uid, agora=None):
    """(itens publicos ordenados desc, nao_lidos). Expirados e
    excluidos somem; lista corta em CORREIO_LISTA_MAX, nao_lidos
    conta todos os vigentes. As 3 listagens (individual, estado,
    global) vao em paralelo e o resultado fica em cache TTL
    invalidado por qualquer escrita em correio/correio_estado do
    uid ou em correio_global (enviar/coletar/ler/excluir)."""
    cacheado = _cache_pegar(_cache_correio, uid)
    if cacheado is not _CACHE_MISS:
        return cacheado
    agora = agora or time.time()
    individuais, estados_lista, globais = _paralelo([
        lambda: _listar_docs(sa, f"correio/{uid}/itens"),
        lambda: _listar_docs(sa, f"correio_estado/{uid}/itens"),
        lambda: _listar_docs(sa, "correio_global")])
    itens = []
    for item_id, campos in individuais:
        if int(campos.get("expira_em") or 0) <= agora:
            continue
        itens.append(_item_correio_publico(item_id, campos))
    estados = dict(estados_lista)
    for item_id, campos in globais:
        if int(campos.get("expira_em") or 0) <= agora:
            continue
        estado = estados.get(item_id) or {}
        if estado.get("excluido"):
            continue
        itens.append(_item_correio_publico(
            item_id, campos, estado, global_=True))
    itens.sort(key=lambda i: i["criado_em"], reverse=True)
    nao_lidos = sum(1 for i in itens if not i["lido"])
    resultado = (itens[:CORREIO_LISTA_MAX], nao_lidos)
    _cache_guardar(_cache_correio, uid, resultado,
                   CACHE_CORREIO_TTL)
    return resultado

def _contar_nao_lidos(sa, uid):
    try:
        return _listar_correio(sa, uid)[1]
    except Exception:
        return 1

def _resumo_sistemas_sync(uid):
    """{pedidos_recebidos, correio_nao_lidos} pro push
    resumo_sistemas apos autenticar (listas de amigos e correio
    em paralelo, ambas com cache). None sem backend."""
    sa = _service_account()
    if sa is None or not uid:
        return None
    def aquecer_perfil():
        perfil = _perfil_registrado(sa, uid, {})
        _resolver_nick(sa, perfil["nome"])
    (_amigos, pedidos), (_itens, nao_lidos), _aquecido = _paralelo([
        lambda: _listas_amigos(sa, uid),
        lambda: _listar_correio(sa, uid),
        aquecer_perfil])
    return {"pedidos_recebidos": sum(
                1 for _u, campos in pedidos
                if campos.get("direcao") == "recebida"),
            "correio_nao_lidos": nao_lidos}

def _creditar_anexos(uid, nova, anexos, tem_skins, agora):
    """Aplica anexos na carteira (dict mutado) e devolve
    (writes de skins concedidas, skins concedidas). Skin ja
    possuida no anexo nao concede nem compensa (documentado)."""
    nova["gratis"] += anexos["gratis"]
    nova["paga"] += anexos["paga"]
    nova["xp"] += anexos["xp"]
    writes, concedidas = [], []
    for skin_id in anexos["skins"]:
        if skin_id not in tem_skins and _skin_info(skin_id):
            concedidas.append(skin_id)
            writes.append(_write_conceder_skin(uid, skin_id, agora))
    return writes, concedidas

def _correio_coletar(sa, uid, item_id):
    item_id = str(item_id or "")[:64]
    if not item_id:
        return _sis(False, "dados_invalidos")
    agora = time.time()
    tx_id = _id_deterministico(uid, "correio", item_id)
    def funcao(ler, listar, ler_bruto):
        individual = ler(f"correio/{uid}/itens/{item_id}")
        global_doc = None
        estado = None
        if individual is None:
            global_doc = ler(f"correio_global/{item_id}")
            estado = ler(f"correio_estado/{uid}/itens/{item_id}") or {}
            if global_doc is None or estado.get("excluido"):
                raise _AbortarTx(_sis(False, "nao_encontrado",
                                      "Correio nao encontrado."))
        campos = individual if individual is not None else global_doc
        carteira = ler(f"carteiras/{uid}")
        if int(campos.get("expira_em") or 0) <= agora:
            raise _AbortarTx(_sis(False, "expirado",
                                  carteira=carteira_publica(carteira)))
        coletado = bool(campos.get("coletado")) if individual \
            is not None else bool(estado.get("coletado"))
        if coletado or ler(f"transacoes/{tx_id}") is not None:
            raise _AbortarTx(_sis(False, "ja_coletado",
                                  carteira=carteira_publica(carteira)))
        anexos = _anexos_publicos(campos.get("anexos"))
        inventario = listar(f"inventarios/{uid}/skins")
        tem = {doc_id for doc_id, _ in inventario}
        nova = _carteira_base(carteira)
        writes_skins, concedidas = _creditar_anexos(
            uid, nova, anexos, tem, agora)
        writes = list(writes_skins)
        if individual is not None:
            writes.append(_write_doc(
                f"correio/{uid}/itens/{item_id}",
                dict(campos, lido=True, coletado=True)))
        else:
            writes.append(_write_doc(
                f"correio_estado/{uid}/itens/{item_id}",
                dict(estado, lido=True, coletado=True,
                     excluido=False)))
        writes.append(_write_carteira(uid, nova, agora))
        writes += _writes_padrao(
            uid, [c for _, c in inventario], agora)
        snapshot = _write_snapshot_ranqueada(
            uid, ler_bruto(f"ranqueada/{uid}"), nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        writes.append(_write_tx(
            tx_id, uid, "correio_coleta", "correio", agora,
            gratis_delta=anexos["gratis"], paga_delta=anexos["paga"],
            xp_delta=anexos["xp"], correio_id=item_id,
            skins_concedidas=",".join(concedidas)))
        return _sis(True, dados={
            "id": item_id, "anexos": anexos,
            "skins_concedidas": concedidas},
            carteira=carteira_publica(nova)), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"correio/{uid}/itens/{item_id}",
        f"correio_global/{item_id}",
        f"correio_estado/{uid}/itens/{item_id}",
        f"carteiras/{uid}", f"transacoes/{tx_id}",
        f"ranqueada/{uid}"],
        prefetch_listas=[f"inventarios/{uid}/skins"])

def _correio_coletar_tudo(sa, uid):
    """Lote razoavel: ate CORREIO_LISTA_MAX itens vigentes com
    anexo nao coletado, tudo numa transacao so."""
    agora = time.time()
    itens, _ = _listar_correio(sa, uid, agora)
    alvos = [i for i in itens if i["tem_anexo"] and not i["coletado"]]
    if not alvos:
        carteira = _ler_doc(sa, f"carteiras/{uid}")
        return _sis(True, dados={"coletados": 0, "gratis_delta": 0,
                                 "paga_delta": 0, "xp_delta": 0,
                                 "skins_concedidas": []},
                    carteira=carteira_publica(carteira))
    def funcao(ler, listar, ler_bruto):
        carteira = ler(f"carteiras/{uid}")
        inventario = listar(f"inventarios/{uid}/skins")
        tem = {doc_id for doc_id, _ in inventario}
        nova = _carteira_base(carteira)
        writes, concedidas = [], []
        total = {"gratis": 0, "paga": 0, "xp": 0}
        coletados = 0
        for alvo in alvos:
            item_id = alvo["id"]
            tx_id = _id_deterministico(uid, "correio", item_id)
            if ler(f"transacoes/{tx_id}") is not None:
                continue
            if alvo["global"]:
                campos = ler(f"correio_global/{item_id}")
                estado = ler(
                    f"correio_estado/{uid}/itens/{item_id}") or {}
                if campos is None or estado.get("excluido") \
                        or estado.get("coletado"):
                    continue
                writes.append(_write_doc(
                    f"correio_estado/{uid}/itens/{item_id}",
                    dict(estado, lido=True, coletado=True,
                         excluido=False)))
            else:
                campos = ler(f"correio/{uid}/itens/{item_id}")
                if campos is None or campos.get("coletado"):
                    continue
                writes.append(_write_doc(
                    f"correio/{uid}/itens/{item_id}",
                    dict(campos, lido=True, coletado=True)))
            if int(campos.get("expira_em") or 0) <= agora:
                writes.pop()
                continue
            anexos = _anexos_publicos(campos.get("anexos"))
            w_skins, novas_skins = _creditar_anexos(
                uid, nova, anexos, tem, agora)
            tem.update(novas_skins)
            concedidas += novas_skins
            writes += w_skins
            for k in total:
                total[k] += anexos[k]
            writes.append(_write_tx(
                tx_id, uid, "correio_coleta", "correio", agora,
                gratis_delta=anexos["gratis"],
                paga_delta=anexos["paga"], xp_delta=anexos["xp"],
                correio_id=item_id,
                skins_concedidas=",".join(novas_skins)))
            coletados += 1
        if not coletados:
            return _sis(True, dados={
                "coletados": 0, "gratis_delta": 0, "paga_delta": 0,
                "xp_delta": 0, "skins_concedidas": []},
                carteira=carteira_publica(carteira)), []
        writes.append(_write_carteira(uid, nova, agora))
        writes += _writes_padrao(
            uid, [c for _, c in inventario], agora)
        snapshot = _write_snapshot_ranqueada(
            uid, ler_bruto(f"ranqueada/{uid}"), nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        return _sis(True, dados={
            "coletados": coletados,
            "gratis_delta": total["gratis"],
            "paga_delta": total["paga"], "xp_delta": total["xp"],
            "skins_concedidas": concedidas},
            carteira=carteira_publica(nova)), writes
    prefetch = [f"carteiras/{uid}", f"ranqueada/{uid}"]
    for alvo in alvos:
        prefetch.append("transacoes/" + _id_deterministico(
            uid, "correio", alvo["id"]))
        if alvo["global"]:
            prefetch += [f"correio_global/{alvo['id']}",
                         f"correio_estado/{uid}/itens/{alvo['id']}"]
        else:
            prefetch.append(f"correio/{uid}/itens/{alvo['id']}")
    return _executar_transacao(
        sa, funcao, prefetch=prefetch,
        prefetch_listas=[f"inventarios/{uid}/skins"])

def _correio_ler_excluir(sa, uid, item_id, excluir):
    """ler: marca lido. excluir: individual apaga o doc, global
    marca excluido no estado (anexo nao coletado some junto — a
    confirmacao e do cliente)."""
    item_id = str(item_id or "")[:64]
    if not item_id:
        return _sis(False, "dados_invalidos")
    def funcao(ler, listar, ler_bruto):
        individual = ler(f"correio/{uid}/itens/{item_id}")
        if individual is not None:
            if excluir:
                writes = [_write_delete(f"correio/{uid}/itens/{item_id}")]
            else:
                writes = [_write_doc(f"correio/{uid}/itens/{item_id}",
                                     dict(individual, lido=True))]
            return _sis(True, dados={"id": item_id}), writes
        global_doc = ler(f"correio_global/{item_id}")
        estado = ler(f"correio_estado/{uid}/itens/{item_id}") or {}
        if global_doc is None or estado.get("excluido"):
            raise _AbortarTx(_sis(False, "nao_encontrado",
                                  "Correio nao encontrado."))
        novo_estado = dict(estado, lido=True,
                           excluido=bool(excluir))
        return _sis(True, dados={"id": item_id}), [_write_doc(
            f"correio_estado/{uid}/itens/{item_id}", novo_estado)]
    return _executar_transacao(sa, funcao, prefetch=[
        f"correio/{uid}/itens/{item_id}",
        f"correio_global/{item_id}",
        f"correio_estado/{uid}/itens/{item_id}"])


# --- Despacho do protocolo sistema ---
ACOES_PUBLICAS = ("gacha_info", "eventos")  # catalogo, sem progresso
ACOES_CONVITE = ("amigo_convidar", "amigo_aceitar_convite",
                 "amigo_recusar_convite", "amigo_cancelar_convite")
# Leituras nao esperam mutacao/heartbeat na mesma conexao (nem
# entre si, ate o teto do semaforo); o resto e mutacao e
# serializa por uid (ver _tratar_sistema).
ACOES_LEITURA_SISTEMA = ("estado_conta", "eventos", "missoes",
                         "gacha_info", "amigos", "correio",
                         "preload")
CONVITE_VALIDADE_SEG = 60

def _estado_conta(sa, uid, reserva):
    _sincronizar_foto_google(sa, uid, reserva.get("provedor", ""),
                             reserva.get("foto_google", ""))
    # batchGet perfil+carteira+ranqueada em paralelo com skins.
    docs, skins_lista = _paralelo([
        lambda: _ler_varios(sa, [f"perfis/{uid}",
                                 f"carteiras/{uid}",
                                 f"ranqueada/{uid}"]),
        lambda: _listar_docs(sa, f"inventarios/{uid}/skins")])
    if docs[f"perfis/{uid}"]:
        _cache_guardar(_cache_perfil_reg, uid,
                       docs[f"perfis/{uid}"],
                       CACHE_PERFIL_REG_TTL)
    perfil = _perfil_registrado(sa, uid, reserva)
    carteira = docs[f"carteiras/{uid}"]
    ranqueada = docs[f"ranqueada/{uid}"]
    skins = [doc_id for doc_id, _ in skins_lista]
    xp = int((carteira or {}).get("xp") or 0)
    patente = None
    if ranqueada is not None:
        patente = patente_de_pontos(
            int(ranqueada.get("pontos") or 0), perfil["genero"])
    dados = {"uid": uid, "nome": perfil["nome"],
             "genero": perfil["genero"], "provedor": perfil["provedor"],
             "nivel": nivel_de_xp(xp), "xp": xp, "patente": patente,
             "skins": sorted(skins), "banido": False,
             "foto": _foto_do_uid(sa, uid),
             "foto_google_disponivel": bool(
                 _url_foto_google_valida(
                     reserva.get("foto_google")))}
    dados["pintura"] = _pintura_do_uid(sa, uid)
    dados["presets"] = list(dados["pintura"]["presets"])
    return _sis(True, dados=dados,
                carteira=carteira_publica(carteira))

def _preload(sa, uid, reserva):
    """Pre-carga do lobby numa chamada so: dados =
    {eventos, missoes, amigos, correio, gacha} (cada um no MESMO
    formato da acao individual) + carteira no envelope.
    progresso/carteira lidos 1x num batchGet, em paralelo com as
    listas de amigos e correio (com cache); perfis dos amigos
    num batchGet so. Cliente abre as 5 telas sem 5 idas."""
    _sincronizar_foto_google(sa, uid, reserva.get("provedor", ""),
                             reserva.get("foto_google", ""))
    docs, listas_amigos, (itens, nao_lidos) = _paralelo([
        lambda: _ler_varios(sa, [f"progresso/{uid}",
                                 f"carteiras/{uid}"]),
        lambda: _listas_amigos(sa, uid),
        lambda: _listar_correio(sa, uid)])
    progresso = docs[f"progresso/{uid}"] or {}
    carteira = docs[f"carteiras/{uid}"]
    dados = {
        "eventos": _dados_eventos(progresso),
        "missoes": _dados_missoes(progresso, carteira,
                                  time.time()),
        "amigos": _dados_amigos(sa, uid, listas_amigos),
        "correio": {"itens": itens, "nao_lidos": nao_lidos},
        "gacha": _dados_gacha_info(),
        "foto": _foto_do_uid(sa, uid),
        "foto_google_disponivel": bool(
            _url_foto_google_valida(reserva.get("foto_google"))),
    }
    dados["pintura"] = _pintura_do_uid(sa, uid)
    dados["presets"] = list(dados["pintura"]["presets"])
    return _sis(True, dados=dados,
                carteira=carteira_publica(carteira))

def _checar_acesso(uid):
    """Motivo de recusa geral (banido/backend) ou None. Sync."""
    if _service_account() is None:
        return "backend_nao_configurado"
    if verificar_banimento(uid):
        return "banido"
    return None

def _executar_sistema_sync(uid, reserva, acao, dados):
    """Acoes sistema que so mexem no Firestore (thread). Convites
    sao async (presenca/salas) e ficam fora daqui."""
    # gacha_info e catalogo publico puro (preco/tabela): sem ban
    # check nem backend — nao vaza nada de ninguem. Girar continua
    # checado. eventos mantem o ban check (devolve progresso/
    # carteira do proprio jogador), mas ele sai do cache.
    if acao == "gacha_info":
        return _sis(True, dados=_dados_gacha_info())
    sa = _service_account()
    if sa is None:
        if acao == "eventos":
            return _sis(True, dados=_dados_eventos(None))
        return _sis(False, "backend_nao_configurado")
    ban = verificar_banimento(uid)
    if ban:
        return _sis(False, "banido", mensagem_banimento(ban))
    dados = dados if isinstance(dados, dict) else {}
    try:
        if acao == "preload":
            return _preload(sa, uid, reserva)
        if acao == "estado_conta":
            return _estado_conta(sa, uid, reserva)
        if acao in ("eventos", "missoes"):
            docs = _ler_varios(sa, [f"progresso/{uid}",
                                    f"carteiras/{uid}"])
            progresso = docs[f"progresso/{uid}"] or {}
            carteira = docs[f"carteiras/{uid}"]
            dados_acao = _dados_eventos(progresso) \
                if acao == "eventos" else _dados_missoes(
                    progresso, carteira, time.time())
            return _sis(True, dados=dados_acao,
                        carteira=carteira_publica(carteira))
        if acao == "evento_coletar":
            return _coletar_evento(sa, uid, dados.get("evento_id"))
        if acao == "missao_coletar":
            return _coletar_missao(sa, uid, dados.get("missao_id"))
        if acao == "heartbeat":
            return _heartbeat(sa, uid, dados.get("em_partida") is True)
        if acao == "gacha_girar":
            return _girar_gacha(sa, uid, str(dados.get("moeda", "")),
                                str(dados.get("giro_id", "")))
        if acao == "amigos":
            return _sis(True, dados=_dados_amigos(sa, uid))
        if acao == "foto_equipar":
            return _equipar_foto(sa, uid, reserva, dados)
        if acao == "pintura_salvar":
            return _salvar_pintura(sa, uid, dados)
        if acao in ("amigo_pedir", "amigo_responder", "amigo_remover",
                    "amigo_cancelar_pedido"):
            perfil = _perfil_registrado(sa, uid, reserva)
            if acao == "amigo_pedir":
                return _amigo_pedir(sa, uid, perfil, dados.get("nome"))
            if acao == "amigo_responder":
                return _amigo_responder(
                    sa, uid, perfil, dados.get("nome"),
                    dados.get("aceitar") is True)
            if acao == "amigo_cancelar_pedido":
                return _amigo_cancelar_pedido(
                    sa, uid, dados.get("nome"))
            return _amigo_remover(sa, uid, dados.get("nome"))
        if acao == "correio":
            itens, nao_lidos = _listar_correio(sa, uid)
            return _sis(True, dados={"itens": itens,
                                     "nao_lidos": nao_lidos})
        if acao == "correio_coletar":
            return _correio_coletar(sa, uid, dados.get("id"))
        if acao == "correio_coletar_tudo":
            return _correio_coletar_tudo(sa, uid)
        if acao == "correio_excluir":
            return _correio_ler_excluir(sa, uid, dados.get("id"), True)
        if acao == "correio_ler":
            return _correio_ler_excluir(sa, uid, dados.get("id"), False)
        return _sis(False, "acao_desconhecida")
    except Exception as e:
        print("sistema", acao, "falhou:", type(e).__name__, e)
        motivo = "conflito" if "conflito" in str(e) \
            else "backend_indisponivel"
        return _sis(False, motivo)

async def _responder_sistema(ws, acao, pedido_id, resultado):
    await _despachar_pushes(resultado.get("pushes"))
    await enviar(ws, {
        "tipo": "sistema_resultado", "acao": acao,
        "pedido_id": pedido_id, "ok": resultado["ok"],
        "motivo": resultado["motivo"],
        "mensagem": resultado["mensagem"],
        "dados": resultado["dados"],
        "carteira": resultado["carteira"]})

# Mutacoes sistema do mesmo uid executam uma de cada vez (duas
# coletas/giros/heartbeats simultaneos nao disputam transacao a
# toa); leituras nao pegam este lock e nao esperam atras delas.
_locks_mutacao = {}  # uid -> [asyncio.Lock, referencias]
_locks_mutacao_guard = threading.Lock()
_lock_convites = asyncio.Lock()

@contextlib.asynccontextmanager
async def _lock_mutacao_uid(uid):
    with _locks_mutacao_guard:
        entrada = _locks_mutacao.get(uid)
        if entrada is None:
            entrada = _locks_mutacao[uid] = [asyncio.Lock(), 0]
        entrada[1] += 1
    try:
        async with entrada[0]:
            yield
    finally:
        with _locks_mutacao_guard:
            entrada[1] -= 1
            if entrada[1] <= 0:
                _locks_mutacao.pop(uid, None)

async def _sistema_na_conexao(ws, estado, dados):
    """Tarefa sistema concorrente da conexao (ver tratar): leitura
    com teto de simultaneas, mutacao serializada por uid dentro
    de _tratar_sistema. Respostas podem chegar fora de ordem —
    pedido_id correlaciona; push da acao vai antes do resultado
    dela, como sempre."""
    acao = str(dados.get("acao", ""))[:48]
    try:
        if acao in ACOES_LEITURA_SISTEMA:
            sem = estado.get("_sem_leitura")
            if sem is None:
                sem = estado["_sem_leitura"] = asyncio.Semaphore(8)
            async with sem:
                await _tratar_sistema(ws, estado, dados)
        else:
            await _tratar_sistema(ws, estado, dados)
    except Exception as e:
        print("sistema na conexao falhou:", type(e).__name__, e)
        # Cliente nao fica esperando pra sempre: resultado de erro
        # com o mesmo pedido_id (antes a excecao derrubava a
        # conexao inteira no laco de tratar).
        await _responder_sistema(
            ws, acao, str(dados.get("pedido_id", ""))[:64],
            _sis(False, "backend_indisponivel"))

async def _tratar_sistema(ws, estado, dados):
    acao = str(dados.get("acao", ""))[:48]
    pedido_id = str(dados.get("pedido_id", ""))[:64]
    token = dados.get("token")
    uid = estado.get("uid")
    if token:
        identidade = await asyncio.to_thread(validar_identidade, token)
        if not identidade:
            await _responder_sistema(
                ws, acao, pedido_id, _sis(False, "sem_login"))
            return
        if uid and uid != identidade["uid"]:
            _remover_presenca(ws, estado)  # presenca era do uid velho
        uid = identidade["uid"]
        estado["uid"] = uid
        _registrar_identidade(
            estado, identidade,
            agendar_foto=acao not in (
                "estado_conta", "preload", "foto_equipar"))
    if not uid:
        if acao == "gacha_info":
            await _responder_sistema(
                ws, acao, pedido_id,
                _sis(True, dados=_dados_gacha_info()))
        elif acao == "eventos":
            await _responder_sistema(
                ws, acao, pedido_id,
                _sis(True, dados=_dados_eventos(None)))
        else:
            await _responder_sistema(
                ws, acao, pedido_id, _sis(False, "sem_login"))
        return
    corpo = dados.get("dados") if isinstance(dados.get("dados"), dict) \
        else {}
    reserva = {"nome": estado.get("nome", ""),
               "genero": estado.get("genero", "M"),
               "provedor": estado.get("provedor", ""),
               "foto_google": estado.get("foto_google", "")}
    if acao not in ("estado_conta", "preload", "foto_equipar"):
        # Presenca/sistema tambem sincroniza a claim (ex.: abrir
        # amigos): estado/preload sincronizam direto no sync.
        _agendar_sincronizacao_foto(
            uid, reserva["provedor"], reserva["foto_google"])
    async def executar():
        if acao in ACOES_CONVITE:
            motivo = await asyncio.to_thread(_checar_acesso, uid)
            if motivo:
                mensagem = ""
                if motivo == "banido":
                    ban = await asyncio.to_thread(
                        verificar_banimento, uid)
                    mensagem = mensagem_banimento(ban)
                return _sis(False, motivo, mensagem)
            # Convites mexem em salas/presenca dos DOIS lados:
            # um de cada vez no servidor inteiro (sao raros).
            async with _lock_convites:
                return await _executar_convite(
                    ws, estado, uid, acao, corpo)
        return await asyncio.to_thread(
            _executar_sistema_sync, uid, reserva, acao, corpo)
    if acao in ACOES_LEITURA_SISTEMA:
        resultado = await executar()
    else:
        async with _lock_mutacao_uid(uid):
            resultado = await executar()
    await _responder_sistema(ws, acao, pedido_id, resultado)

# --- Convites de amigo: x1 comum (nao ranqueada), 60s, em memoria ---
def _convite_do_par(uid_a, uid_b):
    for convite_id, convite in convites.items():
        if {convite["de_uid"], convite["para_uid"]} == {uid_a, uid_b}:
            return convite_id, convite
    return None, None

async def _expirar_convite(convite_id):
    await asyncio.sleep(CONVITE_VALIDADE_SEG + 1)
    convite = convites.pop(convite_id, None)
    if not convite:
        return
    await _push_uid(convite["de_uid"], {
        "tipo": "amigo_convite_recusado",
        "para_nome": convite["para_nome"],
        "convite_id": convite_id, "motivo": "expirado"})
    await _push_uid(convite["para_uid"], {
        "tipo": "amigo_convite_recusado",
        "para_nome": convite["de_nome"],
        "convite_id": convite_id, "motivo": "expirado"})

def _ws_presenca_livre(uid):
    """Conexao de presenca do uid fora de partida, ou None.
    Sala encerrada (pos-partida/revanche) nao prende a presenca."""
    for ws in presenca.get(uid, ()):
        estado = conexoes.get(ws)
        if estado is None:
            continue
        codigo = estado.get("codigo")
        sala = salas.get(codigo) if codigo else None
        if codigo is None or sala is None or sala["encerrada"]:
            return ws
    return None

async def _executar_convite(ws, estado, uid, acao, dados):
    agora = time.time()
    if acao == "amigo_convidar":
        def preparar():
            sa = _service_account()
            alvo = _resolver_nick(sa, dados.get("nome"))
            if not alvo:
                return None
            outro_uid, outro_nome, outro_genero = alvo
            amizade = _ler_doc(sa, f"amizades/{uid}/amigos/{outro_uid}")
            perfil = _perfil_registrado(
                sa, uid, {"nome": estado.get("nome", ""),
                          "genero": estado.get("genero", "M")})
            return outro_uid, outro_nome, outro_genero, \
                amizade is not None, perfil, _foto_do_uid(sa, uid), \
                _pintura_do_uid(sa, uid)
        try:
            prep = await asyncio.to_thread(preparar)
        except Exception as e:
            print("convidar falhou:", type(e).__name__, e)
            return _sis(False, "backend_indisponivel")
        if prep is None:
            return _sis(False, "nao_encontrado",
                        "Jogador não encontrado com esse nome.")
        outro_uid, outro_nome, outro_genero, eh_amigo, perfil, \
            minha_foto, minha_pintura = prep
        cor_presets_de, cor_erro = _validar_cor_presets_perfil(
            dados, uid, {"pintura": minha_pintura},
            estado.get("provedor", ""))
        if cor_erro:
            return _sis(False, cor_erro, _mensagem_cor(cor_erro))
        if outro_uid == uid:
            return _sis(False, "auto_pedido",
                        "Não dá pra convidar você mesmo.")
        if not eh_amigo:
            return _sis(False, "nao_e_amigo")
        codigo_atual = estado.get("codigo")
        sala_atual = salas.get(codigo_atual) if codigo_atual else None
        if (sala_atual is not None and sala_atual["iniciou"]
                and not sala_atual["encerrada"]) \
                or _uid_em_partida(uid):
            return _sis(False, "em_partida",
                        "Sai da partida atual primeiro.")
        if _uid_em_partida(outro_uid):
            return _sis(False, "em_partida",
                        "Teu amigo já está em partida agora.")
        if not _uid_online(outro_uid):
            return _sis(False, "offline",
                        "Teu amigo está offline agora.")
        if _ws_presenca_livre(outro_uid) is None:
            return _sis(False, "alvo_indisponivel",
                        "Teu amigo está indisponível agora.")
        existente_id, existente = _convite_do_par(uid, outro_uid)
        if existente is not None:
            if existente["expira_em"] > agora:
                return _sis(False, "convite_pendente")
            convites.pop(existente_id, None)
        convite_id = secrets.token_hex(8)
        expira_em = int(agora) + CONVITE_VALIDADE_SEG
        convites[convite_id] = {
            "de_uid": uid, "para_uid": outro_uid,
            "de_nome": perfil["nome"], "de_genero": perfil["genero"],
            "de_foto": minha_foto, "cor_presets_de": cor_presets_de,
            "de_provedor": estado.get("provedor", ""),
            "para_nome": outro_nome, "para_genero": outro_genero,
            "expira_em": expira_em, "criado_em": int(agora)}
        asyncio.create_task(_expirar_convite(convite_id))
        return _sis(True, dados={"convite_id": convite_id,
                                 "expira_em": expira_em,
                                 "nome": outro_nome},
                    pushes=[("uid", outro_uid, {
                        "tipo": "amigo_convite",
                        "convite_id": convite_id,
                        "de_nome": perfil["nome"],
                        "de_genero": perfil["genero"],
                        "de_foto": minha_foto,
                        "expira_em": expira_em})])
    convite_id = str(dados.get("convite_id", ""))[:64]
    convite = convites.get(convite_id)
    if acao == "amigo_recusar_convite":
        if convite is None or convite["para_uid"] != uid:
            return _sis(False, "convite_inexistente")
        del convites[convite_id]
        return _sis(True, dados={"convite_id": convite_id},
                    pushes=[("uid", convite["de_uid"], {
                        "tipo": "amigo_convite_recusado",
                        "para_nome": convite["para_nome"],
                        "convite_id": convite_id,
                        "motivo": "recusado"})])
    if acao == "amigo_cancelar_convite":
        if convite is None or convite["de_uid"] != uid:
            return _sis(False, "convite_inexistente")
        del convites[convite_id]
        return _sis(True, dados={"convite_id": convite_id},
                    pushes=[("uid", convite["para_uid"], {
                        "tipo": "amigo_convite_recusado",
                        "para_nome": convite["de_nome"],
                        "convite_id": convite_id,
                        "motivo": "cancelado"})])
    # amigo_aceitar_convite: cria a sala comum ja iniciada com as
    # conexoes de presenca dos dois (elas viram as da partida).
    if convite is None or convite["para_uid"] != uid:
        return _sis(False, "convite_inexistente")
    if convite["expira_em"] <= agora:
        del convites[convite_id]
        return _sis(False, "convite_expirado")
    if _uid_em_partida(uid) or _uid_em_partida(convite["de_uid"]):
        del convites[convite_id]
        return _sis(False, "em_partida",
                    "Um de vocês já está em partida agora.",
                    pushes=[("uid", convite["de_uid"], {
                        "tipo": "amigo_convite_recusado",
                        "para_nome": convite["para_nome"],
                        "convite_id": convite_id,
                        "motivo": "em_partida"})])
    if not _uid_online(convite["de_uid"]):
        del convites[convite_id]
        return _sis(False, "offline",
                    "Teu amigo ficou offline agora.")
    if len(salas) >= MAX_SALAS:
        return _sis(False, "backend_indisponivel", "Servidor cheio.")
    ws_de = _ws_presenca_livre(convite["de_uid"])
    # A conexao de PRESENCA vira a da partida (mesmo se o aceite
    # veio por outra conexao do mesmo uid).
    ws_para = _ws_presenca_livre(uid) or (
        ws if estado.get("codigo") is None else None)
    if ws_de is None or ws_para is None or ws_de is ws_para:
        del convites[convite_id]
        return _sis(False, "alvo_indisponivel",
                    "O amigo não está mais disponível.")
    del convites[convite_id]
    _remover_uid_das_filas(uid)
    _remover_uid_das_filas(convite["de_uid"])
    for ws_lado in (ws_de, ws_para):
        estado_lado = conexoes.get(ws_lado)
        if estado_lado is not None:
            _sair_sala_encerrada(ws_lado, estado_lado)
    lados_perfil = [
        (convite["de_uid"], convite["de_nome"],
         convite["de_genero"]),
        (uid, convite["para_nome"], convite["para_genero"])]
    perfis_lista = await asyncio.gather(*[
        asyncio.to_thread(_perfil_publico_sync, u, n, g)
        for u, n, g in lados_perfil])
    perfis_convite = {u: perfil for (u, _n, _g), perfil
                      in zip(lados_perfil, perfis_lista)}
    cor_presets_para, cor_erro = _validar_cor_presets_perfil(
        dados, uid, perfis_convite[uid], estado.get("provedor", ""))
    if cor_erro:
        return _sis(False, cor_erro, _mensagem_cor(cor_erro))
    de_brancas = secrets.choice([True, False])
    lados = [  # [brancas, pretas]
        {"ws": ws_de, "uid": convite["de_uid"],
         "cor_presets": convite.get("cor_presets_de"),
         "nome": convite["de_nome"], "genero": convite["de_genero"]},
        {"ws": ws_para, "uid": uid,
         "cor_presets": cor_presets_para,
         "nome": convite["para_nome"], "genero": convite["para_genero"]}]
    if not de_brancas:
        lados.reverse()
    codigo = novo_codigo()
    sala = {"codigo": codigo,
            "jogadores": [lados[0]["ws"], lados[1]["ws"]],
            "perfis": [perfis_convite[lados[0]["uid"]],
                       perfis_convite[lados[1]["uid"]]],
            "uids": [lados[0]["uid"], lados[1]["uid"]],
            "cores": None,
            "cor_presets_pendentes": [lados[0].get("cor_presets"),
                                      lados[1].get("cor_presets")],
            "provedores": [
                convite.get("de_provedor", "")
                if lados[0]["uid"] == convite["de_uid"]
                else estado.get("provedor", ""),
                estado.get("provedor", "")
                if lados[1]["uid"] == uid
                else convite.get("de_provedor", "")],
            "ranqueada": False, "classico": False, "bot": None,
            "revanche": None, "abandono": False, "capturas": [[], []],
            "partida_id": secrets.token_hex(16),
            "recompensada": False, "tabuleiro": chess.Board(),
            "iniciou": True, "encerrada": False}
    salas[codigo] = sala
    _inicializar_cores_sala(codigo, sala)
    pushes = []
    minha_cor = None
    for i, lado in enumerate(lados):
        estado_lado = conexoes.get(lado["ws"])
        if estado_lado is not None:
            _remover_presenca(lado["ws"], estado_lado)
            estado_lado.update(codigo=codigo, cor=(i == 0),
                               uid=lado["uid"])
        cor = "brancas" if i == 0 else "pretas"
        if lado["uid"] == uid:
            minha_cor = cor
        pushes.append(("ws", lado["ws"], {
            "tipo": "amigo_partida", "codigo": codigo, "cor": cor,
            "pronta": True, "fen": sala["tabuleiro"].fen(),
            "partida_id": sala["partida_id"],
            "token_retomada": _emitir_token_retomada(sala, i),
            "janela_retomada_seg": JANELA_RETOMADA_SEG,
            **info_sala(sala, i)}))
    for i, lado in enumerate(lados):
        pushes.append(("ws", lado["ws"],
                       _cor_payload_para(sala, i)))
    return _sis(True, dados={"convite_id": convite_id,
                             "codigo": codigo, "cor": minha_cor},
                pushes=pushes)


# --- Painel dev ---
DEV_SESSAO_SEG = 2 * 3600
DEV_LOGIN_MAX_MIN = 5       # tentativas/min por conexao e por IP
DEV_LOGIN_MAX_10MIN = 15    # acima disso o IP bloqueia 10 min
DEV_LOGIN_BLOQUEIO_SEG = 600
_dev_login_bloqueio = {}    # ip -> epoch ate quando esta bloqueado

def _chave_dev():
    return os.environ.get("CHESSLANDS_DEV_CHAVE", "") or ""

def _emitir_sessao_dev():
    """Token de sessao dev: expira.nonce.assinatura HMAC-SHA256
    com a chave do painel (trocar a chave invalida as sessoes)."""
    expira = int(time.time()) + DEV_SESSAO_SEG
    nonce = secrets.token_hex(8)
    assinatura = hmac.new(
        _chave_dev().encode(), f"dev:{expira}:{nonce}".encode(),
        hashlib.sha256).hexdigest()
    return f"{expira}.{nonce}.{assinatura}", expira

def _sessao_dev_valida(sessao):
    chave = _chave_dev()
    if not chave or not sessao:
        return False
    try:
        expira_s, nonce, assinatura = str(sessao).split(".")
        expira = int(expira_s)
    except (ValueError, AttributeError):
        return False
    if expira <= int(time.time()):
        return False
    esperada = hmac.new(
        chave.encode(), f"dev:{expira}:{nonce}".encode(),
        hashlib.sha256).hexdigest()
    return hmac.compare_digest(assinatura, esperada)

def _dev_rate_limit(estado, ip):
    """True se estourou o limite de login dev. Registra a
    tentativa atual. Forte: 5/min por conexao E por IP; 15 em
    10 min pelo mesmo IP bloqueia o IP por 10 min (forca bruta
    distribuida em conexoes novas nao passa)."""
    agora = time.time()
    if _dev_login_bloqueio.get(ip, 0) > agora:
        return True
    estado["dev_tentativas"][:] = [
        t for t in estado["dev_tentativas"] if agora - t < 60]
    tentativas_ip = _dev_login_ip.setdefault(ip, [])
    tentativas_ip[:] = [t for t in tentativas_ip if agora - t < 600]
    ultimo_minuto = sum(1 for t in tentativas_ip if agora - t < 60)
    estourou = len(estado["dev_tentativas"]) >= DEV_LOGIN_MAX_MIN \
        or ultimo_minuto >= DEV_LOGIN_MAX_MIN \
        or len(tentativas_ip) >= DEV_LOGIN_MAX_10MIN
    estado["dev_tentativas"].append(agora)
    tentativas_ip.append(agora)
    if len(tentativas_ip) >= DEV_LOGIN_MAX_10MIN:
        _dev_login_bloqueio[ip] = agora + DEV_LOGIN_BLOQUEIO_SEG
    if len(_dev_login_ip) > 10000:  # poda IPs velhos
        for chave_ip in [k for k, v in _dev_login_ip.items()
                         if not v or agora - v[-1] >= 600]:
            del _dev_login_ip[chave_ip]
            _dev_login_bloqueio.pop(chave_ip, None)
    return estourou

def _dev_resposta(ok, motivo="", mensagem="", dados=None, pushes=None):
    return {"ok": bool(ok), "motivo": motivo,
            "mensagem": mensagem or MENSAGENS_MOTIVO.get(motivo, ""),
            "dados": dados or {}, "pushes": pushes or []}

def _write_dev_acao(acao, alvo_uid, alvo_nome, agora, **detalhes):
    """Auditoria dev_acoes/{id} (toda acao dev grava, alem da
    transacao dev_* quando mexe em saldo/skin/correio)."""
    return _write_doc(f"dev_acoes/{secrets.token_hex(10)}", {
        "acao": acao, "alvo_uid": alvo_uid or "",
        "alvo_nome": alvo_nome or "", "criado_em": int(agora),
        "detalhes_json": json.dumps(detalhes, ensure_ascii=False)})

def _ficha_jogador(sa, uid, nome_exibicao, genero_reserva):
    perfil = _perfil_registrado(
        sa, uid, {"nome": nome_exibicao, "genero": genero_reserva})
    docs, inventario_lista = _paralelo([
        lambda: _ler_varios(sa, [f"carteiras/{uid}",
                                 f"ranqueada/{uid}",
                                 f"progresso/{uid}",
                                 f"banimentos/{uid}"]),
        lambda: _listar_docs(sa, f"inventarios/{uid}/skins")])
    carteira = docs[f"carteiras/{uid}"]
    ranqueada = docs[f"ranqueada/{uid}"]
    progresso = docs[f"progresso/{uid}"] or {}
    banimento = docs[f"banimentos/{uid}"]
    inventario = [{"skin_id": doc_id,
                   "peca": campos.get("peca", ""),
                   "raridade": normalizar_raridade(
                       campos.get("raridade")) or campos.get(
                           "raridade", ""),
                   "pack": campos.get("pack", ""),
                   "equipada": bool(campos.get("equipada"))}
                  for doc_id, campos in inventario_lista]
    xp = int((carteira or {}).get("xp") or 0)
    patente = patente_de_pontos(
        int((ranqueada or {}).get("pontos") or 0),
        perfil["genero"]) if ranqueada is not None else None
    return {"uid": uid, "nome": perfil["nome"],
            "genero": perfil["genero"], "provedor": perfil["provedor"],
            "carteira": carteira_publica(carteira),
            "nivel": nivel_de_xp(xp), "xp": xp,
            "patente": patente,
            "pontos_ranqueada": int((ranqueada or {}).get("pontos") or 0)
            if ranqueada is not None else None,
            "skins": sorted(inventario, key=lambda s: s["skin_id"]),
            "banimento": banimento,
            "banido": verificar_banimento(uid) is not None,
            "progresso": progresso,
            "eventos": _dados_eventos(progresso),
            "missoes": _dados_missoes(progresso, carteira, time.time())}

def _dev_buscar(sa, dados):
    alvo = _resolver_nick(sa, dados.get("nome"))
    if not alvo:
        return _dev_resposta(False, "nao_encontrado",
                             "Jogador não encontrado com esse nome.")
    uid, nome, genero = alvo
    return _dev_resposta(True, dados={
        "jogador": _ficha_jogador(sa, uid, nome, genero)})

def _dev_alvo(sa, dados):
    alvo = _resolver_nick(sa, dados.get("nome"))
    if not alvo:
        raise _AbortarTx(_dev_resposta(
            False, "nao_encontrado",
            "Jogador não encontrado com esse nome."))
    return alvo

def _dev_ajustar_moedas(sa, dados):
    """Define gratis/paga/xp absolutos (so os campos enviados)."""
    ajustes = {}
    for campo in ("gratis", "paga", "xp"):
        if campo in dados and dados[campo] is not None:
            valor = dados[campo]
            if type(valor) is not int or not 0 <= valor <= 10000000:
                return _dev_resposta(False, "dados_invalidos",
                                     f"{campo} invalido.")
            ajustes[campo] = valor
    if not ajustes:
        return _dev_resposta(False, "dados_invalidos",
                             "Nenhum valor pra ajustar.")
    agora = time.time()
    try:
        uid, nome, _genero = _dev_alvo(sa, dados)
    except _AbortarTx as e:
        return e.resultado
    def funcao(ler, listar, ler_bruto):
        carteira = ler(f"carteiras/{uid}")
        nova = _carteira_base(carteira)
        deltas = {campo: ajustes[campo] - nova[campo]
                  for campo in ajustes}
        nova.update(ajustes)
        writes = [_write_carteira(uid, nova, agora),
                  _write_tx(secrets.token_hex(20), uid,
                            "dev_ajustar_moedas", "dev", agora,
                            gratis_delta=deltas.get("gratis", 0),
                            paga_delta=deltas.get("paga", 0),
                            xp_delta=deltas.get("xp", 0)),
                  _write_dev_acao("ajustar_moedas", uid, nome, agora,
                                  ajustes=ajustes, deltas=deltas)]
        snapshot = _write_snapshot_ranqueada(
            uid, ler_bruto(f"ranqueada/{uid}"), nova["xp"], agora)
        if snapshot:
            writes.append(snapshot)
        return _dev_resposta(True, dados={
            "nome": nome, "carteira": carteira_publica(nova)}), writes
    return _executar_transacao(sa, funcao, prefetch=[
        f"carteiras/{uid}", f"ranqueada/{uid}"])

def _dev_remover_skin(sa, dados):
    skin_id = str(dados.get("skin_id", ""))[:64]
    if skin_id in {f"padrao_{p}" for p in PECAS}:
        return _dev_resposta(False, "skin_padrao")
    agora = time.time()
    try:
        uid, nome, _genero = _dev_alvo(sa, dados)
    except _AbortarTx as e:
        return e.resultado
    def funcao(ler, listar, ler_bruto):
        inventario = dict(listar(f"inventarios/{uid}/skins"))
        doc = inventario.get(skin_id)
        if doc is None:
            raise _AbortarTx(_dev_resposta(False, "skin_inexistente"))
        writes = [_write_delete(f"inventarios/{uid}/skins/{skin_id}")]
        desequipada = bool(doc.get("equipada"))
        if desequipada:
            # Equipada removida: a padrao da peca volta a equipar.
            padrao_id = f"padrao_{doc.get('peca', '')}"
            if doc.get("peca") in PECAS:
                if padrao_id in inventario:
                    writes.append(_write_doc(
                        f"inventarios/{uid}/skins/{padrao_id}",
                        dict(inventario[padrao_id], equipada=True)))
                else:
                    writes += _writes_padrao(
                        uid, [c for sid, c in inventario.items()
                              if sid != skin_id], agora)
        writes.append(_write_tx(
            secrets.token_hex(20), uid, "dev_remover_skin", "dev",
            agora, skin_id=skin_id))
        writes.append(_write_dev_acao(
            "remover_skin", uid, nome, agora, skin_id=skin_id,
            estava_equipada=desequipada))
        return _dev_resposta(True, dados={
            "nome": nome, "skin_id": skin_id,
            "estava_equipada": desequipada}), writes
    return _executar_transacao(
        sa, funcao, prefetch_listas=[f"inventarios/{uid}/skins"])

def _dev_banir(sa, dados, banir=True):
    agora = time.time()
    tipo = str(dados.get("tipo", "temporario"))
    horas = dados.get("horas")
    if banir and tipo not in ("temporario", "permanente"):
        return _dev_resposta(False, "dados_invalidos", "Tipo invalido.")
    if banir and tipo == "temporario" and (
            type(horas) not in (int, float) or not 0 < horas <= 24 * 365):
        return _dev_resposta(False, "dados_invalidos",
                             "Horas invalidas.")
    motivo = str(dados.get("motivo", ""))[:200]
    try:
        uid, nome, _genero = _dev_alvo(sa, dados)
    except _AbortarTx as e:
        return e.resultado
    def funcao(ler, listar, ler_bruto):
        if banir:
            doc = {"tipo": tipo, "motivo": motivo,
                   "criado_em": int(agora), "por": "dev",
                   "ate": int(agora + horas * 3600)
                   if tipo == "temporario" else 0}
            writes = [_write_doc(f"banimentos/{uid}", doc)]
            mensagem = mensagem_banimento(doc)
        else:
            doc = None
            writes = [_write_delete(f"banimentos/{uid}")]
            mensagem = ""
        writes.append(_write_tx(
            secrets.token_hex(20), uid,
            "dev_banir" if banir else "dev_desbanir", "dev", agora,
            motivo=motivo))
        writes.append(_write_dev_acao(
            "banir" if banir else "desbanir", uid, nome, agora,
            tipo=tipo if banir else "", horas=horas if banir else None,
            motivo=motivo))
        pushes = []
        if banir:
            pushes.append(("uid", uid, {"tipo": "banido",
                                        "mensagem": mensagem}))
        return _dev_resposta(True, dados={
            "nome": nome, "banimento": doc}, pushes=pushes), writes
    # Presenca nao e removida aqui: o push "banido" ainda precisa
    # chegar nela (despachado depois, em _tratar_dev) e as acoes
    # sistema/convite seguintes ja barram pelo banimento gravado.
    return _executar_transacao(sa, funcao)

def _dev_enviar_correio(sa, dados):
    categoria = str(dados.get("categoria", "sistema"))
    destino = str(dados.get("destino", "")).strip()
    titulo = str(dados.get("titulo", "")).strip()[:120]
    texto = str(dados.get("texto", ""))[:2000]
    anexos_brutos = dados.get("anexos") \
        if isinstance(dados.get("anexos"), dict) else {}
    if categoria not in ("email", "sistema"):
        return _dev_resposta(False, "dados_invalidos",
                             "Categoria invalida (email|sistema).")
    if not titulo or not texto:
        return _dev_resposta(False, "dados_invalidos",
                             "Titulo e texto sao obrigatorios.")
    anexos = {"gratis": 0, "paga": 0, "xp": 0, "skins": []}
    for campo in ("gratis", "paga", "xp"):
        valor = anexos_brutos.get(campo, 0)
        if type(valor) is not int or not 0 <= valor <= 1000000:
            return _dev_resposta(False, "dados_invalidos",
                                 f"Anexo {campo} invalido.")
        anexos[campo] = valor
    skins = anexos_brutos.get("skins") or []
    if not isinstance(skins, list) or len(skins) > 10:
        return _dev_resposta(False, "dados_invalidos",
                             "Lista de skins invalida.")
    for skin_id in skins:
        if _skin_info(str(skin_id)) is None:
            return _dev_resposta(
                False, "dados_invalidos",
                f"Skin nao concedivel: {skin_id} (padrao/desconhecida).")
        if str(skin_id) not in anexos["skins"]:
            anexos["skins"].append(str(skin_id))
    agora = time.time()
    item_id = secrets.token_hex(10)
    campos = {"categoria": categoria, "titulo": titulo,
              "texto": texto, "anexos": anexos,
              "criado_em": int(agora),
              "expira_em": int(agora) + CORREIO_VALIDADE_SEG,
              "lido": False, "coletado": False}
    if destino.lower() in ("todos", "global", "*"):
        caminho = f"correio_global/{item_id}"
        alvo_uid, alvo_nome = "", "todos"
    else:
        alvo = _resolver_nick(sa, destino)
        if not alvo:
            return _dev_resposta(False, "nao_encontrado",
                                 "Destino nao encontrado.")
        alvo_uid, alvo_nome, _genero = alvo
        caminho = f"correio/{alvo_uid}/itens/{item_id}"
    writes = [_write_doc(caminho, campos, criar_apenas=True),
              _write_tx(secrets.token_hex(20), alvo_uid or "todos",
                        "dev_enviar_correio", "dev", agora,
                        correio_id=item_id, categoria=categoria),
              _write_dev_acao("enviar_correio", alvo_uid, alvo_nome,
                              agora, correio_id=item_id,
                              categoria=categoria, titulo=titulo,
                              anexos=anexos)]
    status, _ = _fs(sa, "POST", ":commit", {"writes": writes})
    if status != 200:
        raise RuntimeError(f"commit correio {status}")
    _invalidar_caches(writes)
    pushes = []
    if alvo_uid:
        if _online(alvo_uid):
            pushes.append(("uid", alvo_uid, {
                "tipo": "correio_novo",
                "nao_lidos": _contar_nao_lidos(sa, alvo_uid)}))
    else:
        for uid_online in list(presenca):
            pushes.append(("uid", uid_online, {
                "tipo": "correio_novo",
                "nao_lidos": _contar_nao_lidos(sa, uid_online)}))
    return _dev_resposta(True, dados={
        "id": item_id, "destino": alvo_nome, "categoria": categoria},
        pushes=pushes)

def _dev_deletar(sa, dados):
    """Apaga a conta do Firestore: nomes, perfis, carteiras,
    inventarios, ranqueada, progresso, amizades/pedidos (os dois
    lados), correio/correio_estado e banimento. NAO apaga
    transacoes nem dev_acoes (historico/auditoria ficam) nem o
    usuario no Firebase Auth (sem Admin SDK aqui; o nick libera e
    um novo registro cria conta nova). Exige confirmar=true."""
    if dados.get("confirmar") is not True:
        return _dev_resposta(False, "confirmacao_necessaria",
                             "Confirma a delecao pra continuar.")
    alvo = _resolver_nick(sa, dados.get("nome"))
    if not alvo:
        return _dev_resposta(False, "nao_encontrado",
                             "Jogador não encontrado com esse nome.")
    uid, nome, _genero = alvo
    agora = time.time()
    caminhos = [f"nomes/{nome.lower()}", f"perfis/{uid}",
                f"carteiras/{uid}", f"ranqueada/{uid}",
                f"progresso/{uid}", f"banimentos/{uid}",
                f"fotos_perfil/{uid}"]
    (skins_lista, amigos_lista, pedidos_lista, correio_lista,
     estado_lista) = _paralelo([
        lambda: _listar_docs(sa, f"inventarios/{uid}/skins"),
        lambda: _listar_docs(sa, f"amizades/{uid}/amigos"),
        lambda: _listar_docs(sa, f"pedidos/{uid}/itens"),
        lambda: _listar_docs(sa, f"correio/{uid}/itens"),
        lambda: _listar_docs(sa, f"correio_estado/{uid}/itens")])
    for doc_id, _ in skins_lista:
        caminhos.append(f"inventarios/{uid}/skins/{doc_id}")
    for outro_uid, _ in amigos_lista:
        caminhos.append(f"amizades/{uid}/amigos/{outro_uid}")
        caminhos.append(f"amizades/{outro_uid}/amigos/{uid}")
    for outro_uid, _ in pedidos_lista:
        caminhos.append(f"pedidos/{uid}/itens/{outro_uid}")
        caminhos.append(f"pedidos/{outro_uid}/itens/{uid}")
    for doc_id, _ in correio_lista:
        caminhos.append(f"correio/{uid}/itens/{doc_id}")
    for doc_id, _ in estado_lista:
        caminhos.append(f"correio_estado/{uid}/itens/{doc_id}")
    # Auditoria primeiro: se a delecao falhar no meio, o registro
    # da tentativa existe e repetir a acao termina o servico.
    auditoria = [
        _write_tx(secrets.token_hex(20), uid, "dev_deletar_conta",
                  "dev", agora),
        _write_dev_acao("deletar", uid, nome, agora,
                        documentos=len(caminhos))]
    status, _ = _fs(sa, "POST", ":commit", {"writes": auditoria})
    if status != 200:
        raise RuntimeError(f"commit auditoria {status}")
    _invalidar_caches(auditoria)
    for i in range(0, len(caminhos), 400):
        writes = [_write_delete(c) for c in caminhos[i:i + 400]]
        status, _ = _fs(sa, "POST", ":commit", {"writes": writes})
        if status != 200:
            raise RuntimeError(f"commit deletar {status}")
        _invalidar_caches(writes)
    presenca.pop(uid, None)
    return _dev_resposta(True, dados={
        "nome": nome, "uid": uid,
        "documentos_apagados": len(caminhos)})

def _dev_catalogo():
    skins = []
    for item in sorted(_itens_catalogo_loja().values(),
                       key=lambda i: (i["ordem"], i["id"])):
        skins.append({"skin_id": item["id"], "nome": item["nome"],
                      "peca": item["peca"],
                      "raridade": item["raridade"],
                      "pack": item["pack"], "ativo": item["ativo"],
                      "preco_gratis": item["preco_gratis"],
                      "preco_paga": item["preco_paga"]})
    return {"skins": skins, "gacha": _dados_gacha_info(),
            "eventos": _dados_eventos(None)}

def _executar_dev_sync(acao, dados):
    sa = _service_account()
    if acao == "catalogo":
        return _dev_resposta(True, dados=_dev_catalogo())
    if sa is None:
        return _dev_resposta(False, "backend_nao_configurado")
    try:
        if acao == "buscar":
            return _dev_buscar(sa, dados)
        if acao == "ajustar_moedas":
            return _dev_ajustar_moedas(sa, dados)
        if acao == "remover_skin":
            return _dev_remover_skin(sa, dados)
        if acao == "banir":
            return _dev_banir(sa, dados, True)
        if acao == "desbanir":
            return _dev_banir(sa, dados, False)
        if acao == "deletar":
            return _dev_deletar(sa, dados)
        if acao == "enviar_correio":
            return _dev_enviar_correio(sa, dados)
        return _dev_resposta(False, "acao_desconhecida")
    except _AbortarTx as e:
        return e.resultado
    except Exception as e:
        print("dev", acao, "falhou:", type(e).__name__, e)
        return _dev_resposta(False, "backend_indisponivel")

async def _tratar_dev(ws, estado, dados):
    acao = str(dados.get("acao", ""))[:48]
    corpo = dados.get("dados") if isinstance(dados.get("dados"), dict) \
        else {}
    if acao == "login":
        chave = _chave_dev()
        if not chave:
            resultado = _dev_resposta(False, "chave_invalida")
        else:
            ip = ws.remote_address[0] if ws.remote_address else "?"
            if _dev_rate_limit(estado, ip):
                resultado = _dev_resposta(False, "rate_limit")
            elif not hmac.compare_digest(
                    str(dados.get("chave", "")), chave):
                resultado = _dev_resposta(False, "chave_invalida")
            else:
                sessao, expira = _emitir_sessao_dev()
                resultado = _dev_resposta(True, dados={
                    "sessao": sessao, "expira_em": expira})
        await enviar(ws, {"tipo": "dev_resultado", "acao": acao,
                          "ok": resultado["ok"],
                          "motivo": resultado["motivo"],
                          "mensagem": resultado["mensagem"],
                          "dados": resultado["dados"]})
        return
    if not _chave_dev():
        resultado = _dev_resposta(False, "sessao_invalida")
    elif not _sessao_dev_valida(dados.get("sessao")):
        resultado = _dev_resposta(False, "sessao_invalida")
    else:
        resultado = await asyncio.to_thread(
            _executar_dev_sync, acao, corpo)
        await _despachar_pushes(resultado.get("pushes"))
    await enviar(ws, {"tipo": "dev_resultado", "acao": acao,
                      "ok": resultado["ok"],
                      "motivo": resultado["motivo"],
                      "mensagem": resultado["mensagem"],
                      "dados": resultado["dados"]})


# Pagina do painel dev (GET /dev): HTML/JS inline, sem recurso
# externo. A API vai pelo mesmo WebSocket do jogo ({"tipo":"dev"});
# a chave so viaja no login, a sessao fica em sessionStorage.
PAGINA_DEV_HTML = r"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ChessLands — Painel Dev</title>
<style>
body{font-family:system-ui,sans-serif;background:#17121f;color:#eee;
 margin:0;padding:16px;max-width:860px;margin-inline:auto}
h1{font-size:20px} h2{font-size:16px;margin-top:24px}
.card{background:#241a33;border:1px solid #4a3566;border-radius:10px;
 padding:14px;margin:12px 0}
input,select,textarea{background:#120d1a;color:#eee;border:1px solid
 #4a3566;border-radius:6px;padding:8px;margin:4px 4px 4px 0;
 font-size:14px}
textarea{width:96%;min-height:64px}
button{background:#7b4bb7;color:#fff;border:0;border-radius:6px;
 padding:9px 14px;margin:4px 4px 4px 0;cursor:pointer;font-size:14px}
button.perigo{background:#a83232}
pre{white-space:pre-wrap;word-break:break-word;background:#120d1a;
 padding:10px;border-radius:8px;font-size:12px;max-height:320px;
 overflow:auto}
#status{color:#c9a7eb;min-height:20px}
label{font-size:13px;color:#cbb8e6}
.oculto{display:none}
</style>
</head>
<body>
<h1>ChessLands — Painel Dev</h1>
<div id="status"></div>

<div class="card" id="card-login">
  <h2>Login</h2>
  <input type="password" id="chave" placeholder="Chave dev"
    autocomplete="current-password">
  <button id="btn-login">Entrar</button>
</div>

<div id="painel" class="oculto">
  <div class="card">
    <h2>Buscar jogador</h2>
    <input id="busca-nome" placeholder="Nick (3-8 caracteres)">
    <button id="btn-buscar">Buscar</button>
    <pre id="ficha">Nenhum jogador carregado.</pre>
  </div>

  <div class="card">
    <h2>Ajustar moedas (valores absolutos)</h2>
    <label>GoldCoins grátis <input id="aj-gratis" type="number" min="0"></label>
    <label>ChessCoins paga <input id="aj-paga" type="number" min="0"></label>
    <label>XP <input id="aj-xp" type="number" min="0"></label>
    <button id="btn-ajustar">Aplicar no jogador buscado</button>
  </div>

  <div class="card">
    <h2>Remover skin do cofre</h2>
    <select id="rem-skin"></select>
    <button id="btn-remover-skin" class="perigo">Remover skin</button>
  </div>

  <div class="card">
    <h2>Banimento</h2>
    <select id="ban-tipo">
      <option value="temporario">Temporário</option>
      <option value="permanente">Permanente</option>
    </select>
    <label>Horas <input id="ban-horas" type="number" min="1" value="24"></label>
    <input id="ban-motivo" placeholder="Motivo">
    <button id="btn-banir" class="perigo">Banir</button>
    <button id="btn-desbanir">Desbanir</button>
  </div>

  <div class="card">
    <h2>Enviar correio</h2>
    <select id="cor-categoria">
      <option value="email">Email</option>
      <option value="sistema">Sistema</option>
    </select>
    <input id="cor-destino" placeholder="Nick ou 'todos'">
    <input id="cor-titulo" placeholder="Título" style="width:60%">
    <textarea id="cor-texto" placeholder="Texto"></textarea>
    <label>GoldCoins <input id="cor-gratis" type="number" min="0" value="0"></label>
    <label>ChessCoins <input id="cor-paga" type="number" min="0" value="0"></label>
    <label>XP <input id="cor-xp" type="number" min="0" value="0"></label>
    <div id="cor-skins"></div>
    <button id="btn-correio">Enviar correio</button>
  </div>

  <div class="card">
    <h2>Deletar conta</h2>
    <p>Apaga nome, perfil, carteira, cofre, ranqueada, progresso,
    amizades, correio e banimento. Histórico de transações fica.</p>
    <button id="btn-deletar" class="perigo">Deletar jogador buscado</button>
  </div>
</div>

<script>
"use strict";
const $ = id => document.getElementById(id);
let ws = null, pendentes = {}, jogadorAtual = null;

function status(texto){ $("status").textContent = texto; }
function conectar(){
  if(ws && ws.readyState <= 1) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    ws = new WebSocket(proto + "//" + location.host + "/");
    ws.onopen = resolve;
    ws.onerror = reject;
    ws.onmessage = ev => {
      let msg; try{ msg = JSON.parse(ev.data); }catch(e){ return; }
      if(msg.tipo === "dev_resultado" && pendentes[msg.acao]){
        pendentes[msg.acao](msg); delete pendentes[msg.acao];
      }
    };
    ws.onclose = () => { ws = null; };
  });
}
async function dev(acao, dados, extra){
  await conectar();
  return new Promise(resolve => {
    pendentes[acao] = resolve;
    ws.send(JSON.stringify(Object.assign(
      {tipo:"dev", acao:acao, dados:dados || {},
       sessao: sessionStorage.getItem("dev_sessao") || ""}, extra || {})));
  });
}
function mostrar(r){
  status(r.ok ? "OK." : ("Erro: " + (r.mensagem || r.motivo)));
  return r.ok;
}
async function carregarCatalogo(){
  const r = await dev("catalogo");
  if(!r.ok) return;
  const caixa = $("cor-skins"); caixa.textContent = "";
  for(const skin of r.dados.skins){
    const rotulo = document.createElement("label");
    const cx = document.createElement("input");
    cx.type = "checkbox"; cx.value = skin.skin_id;
    cx.className = "cor-skin";
    rotulo.append(cx, document.createTextNode(
      " " + skin.nome + " (" + skin.raridade + ") "));
    caixa.append(rotulo);
  }
}
function abrirPainel(){
  $("card-login").classList.add("oculto");
  $("painel").classList.remove("oculto");
  carregarCatalogo();
}
$("btn-login").onclick = async () => {
  const r = await dev("login", {}, {chave: $("chave").value});
  if(mostrar(r)){
    sessionStorage.setItem("dev_sessao", r.dados.sessao);
    $("chave").value = "";
    abrirPainel();
  }
};
$("chave").addEventListener("keydown", e => {
  if(e.key === "Enter") $("btn-login").click();
});
async function buscar(nome){
  const r = await dev("buscar", {nome: nome});
  if(!mostrar(r)){ jogadorAtual = null; return; }
  jogadorAtual = r.dados.jogador;
  $("ficha").textContent = JSON.stringify(jogadorAtual, null, 2);
  const c = jogadorAtual.carteira || {};
  $("aj-gratis").value = c.gratis ?? "";
  $("aj-paga").value = c.paga ?? "";
  $("aj-xp").value = c.xp ?? "";
  const sel = $("rem-skin"); sel.textContent = "";
  for(const skin of jogadorAtual.skins){
    if(skin.skin_id.startsWith("padrao_")) continue;
    const op = document.createElement("option");
    op.value = skin.skin_id;
    op.textContent = skin.skin_id + (skin.equipada ? " (equipada)" : "");
    sel.append(op);
  }
}
$("btn-buscar").onclick = () => buscar($("busca-nome").value.trim());
function exigirJogador(){
  if(!jogadorAtual){ status("Busca um jogador primeiro."); return false; }
  return true;
}
$("btn-ajustar").onclick = async () => {
  if(!exigirJogador()) return;
  const dados = {nome: jogadorAtual.nome};
  for(const [campo, id] of [["gratis","aj-gratis"],["paga","aj-paga"],
                            ["xp","aj-xp"]]){
    if($(id).value !== "") dados[campo] = Number($(id).value);
  }
  const r = await dev("ajustar_moedas", dados);
  if(mostrar(r)) buscar(jogadorAtual.nome);
};
$("btn-remover-skin").onclick = async () => {
  if(!exigirJogador() || !$("rem-skin").value) return;
  if(!confirm("Remover " + $("rem-skin").value + " do cofre de " +
              jogadorAtual.nome + "?")) return;
  const r = await dev("remover_skin",
    {nome: jogadorAtual.nome, skin_id: $("rem-skin").value});
  if(mostrar(r)) buscar(jogadorAtual.nome);
};
$("btn-banir").onclick = async () => {
  if(!exigirJogador()) return;
  const tipo = $("ban-tipo").value;
  if(!confirm("Banir " + jogadorAtual.nome + " (" + tipo + ")?")) return;
  const r = await dev("banir", {nome: jogadorAtual.nome, tipo: tipo,
    horas: Number($("ban-horas").value || 0),
    motivo: $("ban-motivo").value});
  if(mostrar(r)) buscar(jogadorAtual.nome);
};
$("btn-desbanir").onclick = async () => {
  if(!exigirJogador()) return;
  const r = await dev("desbanir", {nome: jogadorAtual.nome});
  if(mostrar(r)) buscar(jogadorAtual.nome);
};
$("btn-correio").onclick = async () => {
  const skins = [...document.querySelectorAll(".cor-skin:checked")]
    .map(cx => cx.value);
  const r = await dev("enviar_correio", {
    categoria: $("cor-categoria").value,
    destino: $("cor-destino").value.trim(),
    titulo: $("cor-titulo").value, texto: $("cor-texto").value,
    anexos: {gratis: Number($("cor-gratis").value || 0),
             paga: Number($("cor-paga").value || 0),
             xp: Number($("cor-xp").value || 0), skins: skins}});
  mostrar(r);
};
$("btn-deletar").onclick = async () => {
  if(!exigirJogador()) return;
  const nome = jogadorAtual.nome;
  if(prompt("Deletar a conta " + nome + " pra sempre? " +
            "Digita o nick pra confirmar:") !== nome) return;
  const r = await dev("deletar", {nome: nome, confirmar: true});
  if(mostrar(r)){
    jogadorAtual = null;
    $("ficha").textContent = "Conta deletada.";
  }
};
if(sessionStorage.getItem("dev_sessao")) abrirPainel();
</script>
</body>
</html>
"""


async def main():
    porta = int(os.environ.get("PORT", "10000"))
    # ping_interval/timeout: conexao meio-aberta (queda sem FIN) e
    # detectada em ~40s e o abandono ranqueado credita o vencedor,
    # em vez de a sala ficar fantasma por minutos.
    async with websockets.serve(tratar, "0.0.0.0", porta, max_size=MAX_MSG,
                                process_request=processar_http,
                                ping_interval=20, ping_timeout=20):
        loop = asyncio.get_running_loop()
        parar = loop.create_future()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(
                    sig, lambda: parar.done() or parar.set_result(None))
            except (NotImplementedError, RuntimeError):
                pass
        await parar
        await _encerrar_gracioso()

if __name__ == "__main__":
    asyncio.run(main())
