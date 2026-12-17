# Servidor de salas de xadrez (WebSocket) para Render.com - plano gratis
# Anti-cheat: o servidor guarda o estado da partida (python-chess) e so
# aceita lance legal, no turno certo, do jogador certo. Cliente nunca
# manda posicao, so o lance; o servidor confirma e repassa com o FEN.
# Protocolo JSON:
# {"tipo":"criar"} -> {"tipo":"sala","codigo":"...","cor":"brancas"}
# {"tipo":"entrar","codigo":"..."} -> {"tipo":"sala",...,"cor":"pretas"}
# {"tipo":"lance","de":[c,l],"para":[c,l],"promocao":"dama"}
#   -> {"tipo":"lance_confirmado","de":..,"para":..,"fen":"..","resultado":""}
#   ou {"tipo":"erro","mensagem":"Lance ilegal"}
# Coordenadas do cliente: col 0-7 (a-h), lin 0-7 (0 = fileira 8, pretas).
import asyncio, json, mimetypes, os, secrets, time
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

MAX_MSG = 512          # bytes por mensagem
MAX_SALAS = 200
RATE_JANELA = 10.0     # segundos
RATE_MAX = 30          # mensagens por janela, por conexao
PROMOCOES = {"dama": chess.QUEEN, "torre": chess.ROOK,
             "bispo": chess.BISHOP, "cavalo": chess.KNIGHT}

salas = {}  # codigo -> {"jogadores": [ws_brancas, ws_pretas|None], "tabuleiro": chess.Board,
            #            "iniciou": bool, "encerrada": bool}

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
                codigo = novo_codigo()
                salas[codigo] = {"jogadores": [ws, None], "tabuleiro": chess.Board(),
                                 "iniciou": False, "encerrada": False}
                cor = True
                await enviar(ws, {"tipo": "sala", "codigo": codigo, "cor": "brancas",
                                  "fen": salas[codigo]["tabuleiro"].fen()})
            elif tipo == "entrar":
                alvo = str(dados.get("codigo", "")).strip().upper()[:8]
                sala = salas.get(alvo)
                # "iniciou" impede um terceiro de ocupar o lugar de quem
                # desconectou no meio da partida.
                if sala and not sala["iniciou"] and sala["jogadores"][1] is None:
                    codigo = alvo
                    sala["jogadores"][1] = ws
                    sala["iniciou"] = True
                    cor = False
                    await enviar(ws, {"tipo": "sala", "codigo": codigo, "cor": "pretas",
                                      "fen": sala["tabuleiro"].fen()})
                    await enviar(sala["jogadores"][0], {"tipo": "oponente_entrou"})
                else:
                    await enviar(ws, {"tipo": "erro", "mensagem": "Sala nao encontrada ou cheia"})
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

async def main():
    porta = int(os.environ.get("PORT", "10000"))
    async with websockets.serve(tratar, "0.0.0.0", porta, max_size=MAX_MSG,
                                process_request=processar_http):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
