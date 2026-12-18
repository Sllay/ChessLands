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
# skin na loja ({"tipo":"comprar_skin","token":..,"skin_id":..} ->
# {"tipo":"compra",...}): o servidor valida token/saldo pelo catalogo
# DELE (preco do cliente nunca e aceito), debita gratis primeiro
# (1 paga = 10 gratis) e concede a skin no inventario na MESMA
# transacao Firestore, idempotente por uid+skin (repetir = ja_possui,
# sem cobrar de novo). Sem service account responde
# backend_nao_configurado e NAO cobra nem concede nada. O cliente se
# autentica com o ID token do Firebase ({"tipo":"autenticar","token":..}
# ou campo "token" no criar/entrar/recompensa_bot); o token e validado
# contra as chaves publicas do Google, sem segredo. Escrever no
# Firestore exige a service account na variavel de ambiente
# FIREBASE_SERVICE_ACCOUNT_JSON do Render (nunca no repo/chat); sem
# ela o servidor valida e calcula, mas responde creditado=false
# (motivo backend_nao_configurado) e o cliente usa o saldo local
# nao-verificado. Online o servidor valida os lances (recompensa
# confiavel); bot e relato do cliente, limitado por teto diario,
# cooldown e partida minima — o teto e o limite do estrago.
import asyncio, base64, hashlib, json, mimetypes, os, re, secrets
import threading, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit
import chess
import websockets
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

def _resposta_http(status, corpo, tipo="text/plain; charset=utf-8", gzip_enc=False):
    if isinstance(corpo, str):
        corpo = corpo.encode()
    hs = [("Content-Type", tipo),
          ("Content-Length", str(len(corpo))),
          ("Cache-Control", "no-cache")]
    if gzip_enc:
        hs.append(("Content-Encoding", "gzip"))
    return Response(status, "OK" if status == 200 else "Erro", Headers(hs), corpo)

def processar_http(conexao, requisicao):
    # None = deixa o upgrade WebSocket seguir; Response = responde HTTP puro.
    if "upgrade" in requisicao.headers.get("Connection", "").lower():
        return None
    caminho = unquote(urlsplit(requisicao.path).path)
    if caminho == "/economia-status":
        return _resposta_http(200, json.dumps(
            {"backend_configurado": bool(os.environ.get(
                "FIREBASE_SERVICE_ACCOUNT_JSON"))}),
            "application/json")
    if caminho in ("", "/"):
        caminho = "/index.html"
    arquivo = (PASTA_WEB / caminho.lstrip("/")).resolve()
    if PASTA_WEB.resolve() not in arquivo.parents:
        return _resposta_http(404, "ChessLands - nao encontrado")
    # .wasm vai comprimido no repo (limite de upload): serve .gz com
    # Content-Encoding gzip, o navegador descomprime sozinho.
    gz = arquivo.with_name(arquivo.name + ".gz")
    if not arquivo.is_file() and gz.is_file():
        tipo = TIPOS_EXTRA.get(arquivo.suffix.lower()) or "application/octet-stream"
        return _resposta_http(200, gz.read_bytes(), tipo, gzip_enc=True)
    if not arquivo.is_file():
        return _resposta_http(404, "ChessLands - nao encontrado")
    tipo = TIPOS_EXTRA.get(arquivo.suffix.lower()) \
        or mimetypes.guess_type(arquivo.name)[0] or "application/octet-stream"
    return _resposta_http(200, arquivo.read_bytes(), tipo)

MAX_MSG = 4096         # bytes por mensagem (ID token Firebase ~1 KB)
MAX_SALAS = 200
RATE_JANELA = 10.0     # segundos
RATE_MAX = 30          # mensagens por janela, por conexao
PROMOCOES = {"dama": chess.QUEEN, "torre": chess.ROOK,
             "bispo": chess.BISHOP, "cavalo": chess.KNIGHT}

salas = {}  # codigo -> {"jogadores": [ws_brancas|None, ws_pretas|None],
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
    codigo = None
    cor = None  # True = brancas, False = pretas
    uid = None  # conta Firebase autenticada (recompensa), opcional
    tempos = []
    try:
        async for msg in ws:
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
                await enviar(ws, {"tipo": "erro", "mensagem": "JSON invalido"})
                continue
            if not isinstance(dados, dict):
                continue
            tipo = dados.get("tipo")
            if tipo in ("criar", "entrar") and codigo is not None:
                await enviar(ws, {"tipo": "erro", "mensagem": "Ja estas numa sala"})
            elif tipo == "criar":
                if len(salas) >= MAX_SALAS:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Servidor cheio"})
                    continue
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                codigo = novo_codigo()
                # Cor sorteada (cliente novo manda nome/genero; cliente
                # antigo, sem nome, mantem o comportamento antigo:
                # criador de brancas).
                cor = secrets.choice([True, False]) if "nome" in dados else True
                indice = 0 if cor else 1
                jogadores = [None, None]; jogadores[indice] = ws
                perfis = [None, None]; perfis[indice] = perfil_de(dados)
                uids = [None, None]; uids[indice] = uid
                salas[codigo] = {"jogadores": jogadores, "perfis": perfis,
                                 "uids": uids,
                                 "partida_id": secrets.token_hex(16),
                                 "recompensada": False,
                                 "tabuleiro": chess.Board(),
                                 "iniciou": False, "encerrada": False}
                await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                  "cor": "brancas" if cor else "pretas",
                                  "pronta": False,
                                  "fen": salas[codigo]["tabuleiro"].fen(),
                                  **info_sala(salas[codigo], indice)})
            elif tipo == "entrar":
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                alvo = str(dados.get("codigo", "")).strip().upper()[:8]
                sala = salas.get(alvo)
                # "iniciou" impede um terceiro de ocupar o lugar de quem
                # desconectou no meio da partida. Quem entra ocupa o
                # lugar livre (a cor oposta a do criador).
                livre = None
                if sala and not sala["iniciou"]:
                    for i in (0, 1):
                        if sala["jogadores"][i] is None:
                            livre = i
                if sala and livre is not None:
                    codigo = alvo
                    sala["jogadores"][livre] = ws
                    sala["perfis"][livre] = perfil_de(dados)
                    sala["uids"][livre] = uid
                    sala["iniciou"] = True
                    cor = livre == 0
                    await enviar(ws, {"tipo": "sala", "codigo": codigo,
                                      "cor": "brancas" if cor else "pretas",
                                      "pronta": True,
                                      "fen": sala["tabuleiro"].fen(),
                                      **info_sala(sala, livre)})
                    await enviar(sala["jogadores"][1 - livre],
                                 {"tipo": "oponente_entrou",
                                  **info_sala(sala, 1 - livre)})
                else:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Sala nao encontrada ou cheia"})
            elif tipo == "autenticar":
                uid = await asyncio.to_thread(
                    validar_id_token, dados.get("token", "")) or uid
                if uid and codigo in salas and cor is not None:
                    salas[codigo]["uids"][0 if cor else 1] = uid
                if uid:  # carteira zerada + pack padrao, se faltarem
                    asyncio.create_task(asyncio.to_thread(garantir_conta, uid))
                await enviar(ws, {"tipo": "autenticado", "ok": bool(uid)})
            elif tipo == "recompensa_bot":
                # Relato do cliente (partida local): exige conta e
                # partida minima; teto/cooldown/idempotencia em
                # creditar(). Convidado local nem chega aqui (sem
                # token, o cliente credita so no saldo local).
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                partida_id = str(dados.get("partida_id", ""))
                resultado = str(dados.get("resultado", ""))
                dificuldade = str(dados.get("dificuldade", "medio"))
                lances = dados.get("lances"); duracao = dados.get("duracao_seg")
                if not uid:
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
                    await _recompensar(ws, uid, partida_id, "bot",
                                       resultado, dificuldade)
            elif tipo == "comprar_skin":
                # Loja: token no pedido ou conta ja autenticada nesta
                # conexao. Preco/saldo/posse decidem no servidor
                # (comprar()); aqui so autentica e repassa o veredito.
                if dados.get("token"):
                    uid = await asyncio.to_thread(
                        validar_id_token, dados["token"]) or uid
                skin_id = str(dados.get("skin_id", ""))[:64]
                if not uid:
                    await enviar(ws, {"tipo": "compra", "skin_id": skin_id,
                        "ok": False, "motivo": "sem_login",
                        "gratis_delta": 0, "paga_delta": 0,
                        "carteira": None})
                else:
                    r = await asyncio.to_thread(comprar, uid, skin_id)
                    await enviar(ws, {"tipo": "compra",
                                      "skin_id": skin_id, **r})
            elif tipo == "lance" and codigo in salas:
                sala = salas[codigo]
                tabuleiro = sala["tabuleiro"]
                if sala["encerrada"]:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Partida encerrada"})
                    continue
                if sala["jogadores"][0] is None or sala["jogadores"][1] is None:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Oponente ainda nao entrou"})
                    continue
                if tabuleiro.turn != (chess.WHITE if cor else chess.BLACK):
                    await enviar(ws, {"tipo": "erro", "mensagem": "Nao e teu turno"})
                    continue
                try:
                    de = _casa_valida(dados["de"]); para = _casa_valida(dados["para"])
                    nome_promocao = str(dados.get("promocao", "dama")).lower()
                    eh_promocao = _eh_promocao(tabuleiro, de, para)
                    if eh_promocao and nome_promocao not in PROMOCOES:
                        await enviar(ws, {"tipo": "erro", "mensagem": "Promocao invalida"})
                        continue
                    lance = chess.Move(para_casa(de[0], de[1]), para_casa(para[0], para[1]),
                                       promotion=PROMOCOES[nome_promocao] if eh_promocao else None)
                except (KeyError, IndexError, TypeError, ValueError):
                    await enviar(ws, {"tipo": "erro", "mensagem": "Lance malformado"})
                    continue
                if lance not in tabuleiro.legal_moves:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Lance ilegal"})
                    continue
                tabuleiro.push(lance)
                resultado = ""
                if tabuleiro.is_checkmate():
                    resultado = "mate_brancas" if tabuleiro.turn == chess.BLACK else "mate_pretas"
                elif tabuleiro.is_stalemate() or tabuleiro.is_insufficient_material() \
                        or tabuleiro.can_claim_fifty_moves() \
                        or tabuleiro.can_claim_threefold_repetition():
                    resultado = "empate"
                if resultado:
                    sala["encerrada"] = True
                    if not sala["recompensada"] and \
                            len(tabuleiro.move_stack) >= ONLINE_MIN_LANCES:
                        sala["recompensada"] = True
                        for i in (0, 1):
                            if resultado == "empate":
                                res_i = "empate"
                            elif (resultado == "mate_brancas") == (i == 0):
                                res_i = "vitoria"
                            else:
                                res_i = "derrota"
                            asyncio.create_task(_recompensar(
                                sala["jogadores"][i], sala["uids"][i],
                                sala["partida_id"], "online", res_i))
                confirmacao = {"tipo": "lance_confirmado", "de": de, "para": para,
                               "promocao": nome_promocao if eh_promocao else "",
                               "fen": tabuleiro.fen(), "resultado": resultado}
                for jogador in sala["jogadores"]:
                    if jogador is not None:
                        await enviar(jogador, confirmacao)
    except websockets.ConnectionClosed:
        pass
    finally:
        if codigo in salas:
            sala = salas[codigo]
            for i, jogador in enumerate(sala["jogadores"]):
                if jogador is ws:
                    sala["jogadores"][i] = None
            if sala["iniciou"] and not sala["encerrada"] \
                    and not sala["recompensada"] \
                    and len(sala["tabuleiro"].move_stack) >= ABANDONO_MIN_LANCES:
                sala["recompensada"] = True
                for i, jogador in enumerate(sala["jogadores"]):
                    if jogador is not None:
                        asyncio.create_task(_recompensar(
                            jogador, sala["uids"][i], sala["partida_id"],
                            "online", "vitoria"))
            if sala["iniciou"]:
                sala["encerrada"] = True  # sem reconexao: quem saiu, perdeu a sala
            for jogador in sala["jogadores"]:
                if jogador is not None:
                    await enviar(jogador, {"tipo": "oponente_saiu"})
            if all(j is None for j in sala["jogadores"]):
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
# Valores modestos e documentados (ECONOMIA.md). Moeda gratis ♥ e a
# unica ganha jogando; moeda paga ♠ nunca e concedida por partida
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

# Loja: catalogo de venda DO SERVIDOR (espelho de scripts/skins.gd
# vendaveis(); o preco que vale e este — cliente so exibe). Skin
# nova na loja = entrada aqui + no skins.gd, mesmo id/preco.
# Custo sempre em gratis; paga cobre PAGA_VALE_GRATIS cada e so
# entra depois de esgotar o gratis (plano gratis-primeiro).
PAGA_VALE_GRATIS = 10
SKINS_VENDA = {
    "natal_dama": {"peca": "dama", "raridade": "epico", "pack": "natal",
                   "preco_gratis": 300, "preco_paga": 30},
}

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

def decidir_compra(carteira, ja_possui, skin):
    """Puro/testavel: (motivo_recusa|None, nova_carteira,
    usar_gratis, usar_paga). carteira = dict atual ou None."""
    if ja_possui:
        return "ja_possui", carteira, 0, 0
    nova = {"gratis": 0, "paga": 0, "xp": 0, "dia": "",
            "bot_hoje": 0, "online_hoje": 0, "ultimo_bot_em": 0}
    if carteira:
        nova.update({k: carteira[k] for k in nova if k in carteira})
    ok, usar_gratis, usar_paga = plano_pagamento(
        nova["gratis"], nova["paga"], int(skin["preco_gratis"]))
    if not ok:
        return "saldo_insuficiente", carteira, 0, 0
    nova["gratis"] = int(nova["gratis"]) - usar_gratis
    nova["paga"] = int(nova["paga"]) - usar_paga
    nova["xp"] = int(nova["xp"])  # compra nao mexe em XP/contadores
    return None, nova, usar_gratis, usar_paga

def id_transacao_compra(uid, skin_id):
    # Deterministico por uid+skin: retry/repeticao nunca debita 2x
    # (a posse no inventario e a segunda trava, na mesma transacao).
    return hashlib.sha256(f"{uid}:compra:{skin_id}".encode()).hexdigest()[:40]

def nivel_de_xp(xp):
    # Curva unica cliente/servidor: nivel N comeca em 100*(N-1)^2 XP.
    xp = max(0, int(xp))
    return int((xp / 100) ** 0.5) + 1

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
    if not carteira:
        return {"gratis": 0, "paga": 0, "xp": 0, "nivel": 1, "verificado": True}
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

def validar_id_token(token):
    """uid se o ID token Firebase for autentico e vigente, senao None.
    Nao precisa de segredo: assinatura RS256 contra o certificado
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
        return claims["sub"]
    except Exception:
        return None

# --- Firestore via REST com service account (so servidor escreve) ---
# Sem FIREBASE_SERVICE_ACCOUNT_JSON nao ha como escrever com
# seguranca: usar o token do jogador exigiria regra permitindo ele
# escrever o proprio saldo (= cheat por REST). Nesse caso creditar()
# valida/calcula e devolve backend_nao_configurado, com tetos e
# idempotencia best-effort em memoria; o cliente cai no saldo local
# nao-verificado. Passo do dono em ECONOMIA.md.
_sa_cache = {"token": "", "expira": 0}
_memoria = {"tx": set(), "carteiras": {}}
_memoria_lock = threading.Lock()
_FS_BASE = (f"https://firestore.googleapis.com/v1/projects/"
            f"{PROJETO_FIREBASE}/databases/(default)/documents")

def _service_account():
    bruto = os.environ.get("FIREBASE_SERVICE_ACCOUNT_JSON", "")
    if not bruto:
        return None
    try:
        dados = json.loads(bruto)
        return dados if dados.get("client_email") and dados.get("private_key") else None
    except ValueError:
        return None

def _token_acesso(sa):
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
    pedido = urllib.request.Request(
        "https://oauth2.googleapis.com/token",
        data=urllib.parse.urlencode({
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": jwt}).encode())
    with urllib.request.urlopen(pedido, timeout=15) as resp:
        dados = json.loads(resp.read())
    _sa_cache.update(token=dados["access_token"],
                     expira=agora + int(dados.get("expires_in", 3600)))
    return _sa_cache["token"]

def _fs(sa, metodo, caminho, corpo=None):
    pedido = urllib.request.Request(
        _FS_BASE + caminho, method=metodo,
        data=json.dumps(corpo).encode() if corpo is not None else None,
        headers={"Authorization": f"Bearer {_token_acesso(sa)}",
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(pedido, timeout=15) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {}

def _campos(dados):
    saida = {}
    for k, v in dados.items():
        if isinstance(v, bool):
            saida[k] = {"booleanValue": v}
        elif isinstance(v, int):
            saida[k] = {"integerValue": str(v)}
        else:
            saida[k] = {"stringValue": str(v)}
    return saida

def _ler_campos(doc):
    saida = {}
    for k, v in (doc or {}).get("fields", {}).items():
        if "integerValue" in v:
            saida[k] = int(v["integerValue"])
        elif "booleanValue" in v:
            saida[k] = bool(v["booleanValue"])
        elif "stringValue" in v:
            saida[k] = v["stringValue"]
        elif "timestampValue" in v:
            saida[k] = v["timestampValue"]
    return saida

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
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        _s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        carteira = _ler_campos(doc_c) if s_c == 200 else None
        motivo, nova, gratis, xp = decidir_credito(
            carteira, s_t == 200, origem, resultado, dificuldade, agora)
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
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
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
    account nao faz nada (cliente garante o padrao na leitura)."""
    sa = _service_account()
    if sa is None or not uid:
        return False
    agora = time.time()
    try:
        for _ in range(2):
            s_c, _ = _fs(sa, "GET", f"/carteiras/{uid}")
            s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins")
            existentes = [_ler_campos(d)
                          for d in dados_i.get("documents", [])]
            writes = _writes_padrao(uid, existentes, agora)
            if s_c != 200:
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
                return True
            status, _ = _fs(sa, "POST", ":commit", {"writes": writes})
            if status == 200:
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

def _comprar_firestore(sa, uid, skin_id, skin, agora):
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
        s_c, doc_c = _fs(sa, "GET", f"/carteiras/{uid}{q}")
        s_s, _doc_s = _fs(sa, "GET", f"/inventarios/{uid}/skins/{skin_id}{q}")
        s_t, _doc_t = _fs(sa, "GET", f"/transacoes/{tx_id}{q}")
        _s_i, dados_i = _fs(sa, "GET", f"/inventarios/{uid}/skins{q}")
        existentes = [_ler_campos(d) for d in dados_i.get("documents", [])]
        carteira = _ler_campos(doc_c) if s_c == 200 else None
        # tx de compra ja existe = ja comprou (mesmo se o doc da
        # skin sumisse): idempotente, nao cobra de novo.
        motivo, nova, usar_gratis, usar_paga = decidir_compra(
            carteira, s_s == 200 or s_t == 200, skin)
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
                             "paga_delta": -usar_paga, "xp_delta": 0})
        campos_tx["criado_em"] = {"timestampValue": carimbo}
        writes = [
            {"update": {"name": nome_carteira, "fields": campos}},
            {"update": {"name": nome_skin, "fields": campos_skin},
             "currentDocument": {"exists": False}},
            {"update": {"name": nome_tx, "fields": campos_tx},
             "currentDocument": {"exists": False}}]
        writes += _writes_padrao(uid, existentes, agora)
        status, _ = _fs(sa, "POST", ":commit",
                        {"transaction": tx, "writes": writes})
        if status == 200:
            return {"ok": True, "motivo": "",
                    "gratis_delta": -usar_gratis,
                    "paga_delta": -usar_paga,
                    "carteira": carteira_publica(nova)}
        # 409 = corrida (outra compra/credito no meio): reler decide
        # ja_possui/saldo na proxima volta.
    return {"ok": False, "motivo": "conflito", "gratis_delta": 0,
            "paga_delta": 0, "carteira": None}

def comprar(uid, skin_id):
    """Compra de skin (sincrono; chamar via asyncio.to_thread).
    Devolve {ok, motivo, gratis_delta, paga_delta, carteira}.
    Sem service account: backend_nao_configurado, sem cobrar e sem
    conceder (diferente da recompensa, compra nao tem saldo local:
    saldo nao-verificado nao vale na loja)."""
    if skin_id in {f"padrao_{peca}" for peca in PECAS}:
        return {"ok": False, "motivo": "ja_possui",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    skin = SKINS_VENDA.get(skin_id)
    if skin is None:
        return {"ok": False, "motivo": "skin_desconhecida",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    sa = _service_account()
    if sa is None:
        return {"ok": False, "motivo": "backend_nao_configurado",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}
    try:
        return _comprar_firestore(sa, uid, skin_id, skin, time.time())
    except Exception as e:  # rede/credencial: nada foi cobrado
        print("comprar falhou:", type(e).__name__, e)
        return {"ok": False, "motivo": "backend_indisponivel",
                "gratis_delta": 0, "paga_delta": 0, "carteira": None}

async def _recompensar(ws, uid, partida_id, origem, resultado, dificuldade="medio"):
    if not uid or ws is None:
        return
    r = await asyncio.to_thread(creditar, uid, partida_id, origem,
                                resultado, dificuldade)
    await enviar(ws, {"tipo": "recompensa", "origem": origem,
                      "partida_id": partida_id, "resultado": resultado, **r})


async def main():
    porta = int(os.environ.get("PORT", "10000"))
    async with websockets.serve(tratar, "0.0.0.0", porta, max_size=MAX_MSG,
                                process_request=processar_http):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
