import re

def refactor_db():
    with open('storage/db.py', 'r') as f:
        lines = f.readlines()

    out_lines = []
    i = 0
    while i < len(lines):
        line = lines[i]
        
        # Insert the connection manager right before init_db
        if 'async def init_db' in line:
            out_lines.extend([
                "_shared_conns: dict[str, aiosqlite.Connection] = {}\n",
                "\n",
                "async def get_db(db_path: Optional[str] = None) -> aiosqlite.Connection:\n",
                "    path = db_path or settings.database_path\n",
                "    if path not in _shared_conns:\n",
                "        conn = await aiosqlite.connect(path)\n",
                "        conn.row_factory = aiosqlite.Row\n",
                "        _shared_conns[path] = conn\n",
                "    return _shared_conns[path]\n",
                "\n",
                "async def close_db(db_path: Optional[str] = None) -> None:\n",
                "    if db_path is None:\n",
                "        for conn in _shared_conns.values():\n",
                "            await conn.close()\n",
                "        _shared_conns.clear()\n",
                "    else:\n",
                "        conn = _shared_conns.pop(db_path, None)\n",
                "        if conn is not None:\n",
                "            await conn.close()\n",
                "\n\n"
            ])
            out_lines.append(line)
            i += 1
            continue

        # Look for the pattern:
        #     path = db_path or settings.database_path
        #     async with aiosqlite.connect(path) as db:
        if 'path = db_path or settings.database_path' in line and i + 1 < len(lines) and 'async with aiosqlite.connect(path) as db:' in lines[i+1]:
            indent = line[:len(line) - len(line.lstrip())]
            out_lines.append(f"{indent}db = await get_db(db_path)\n")
            i += 2
            
            # Now we must unindent all lines that were inside the async with block until we hit a line that is indented less or equal to `indent`
            block_indent = indent + "    "
            while i < len(lines):
                if lines[i].strip() == '':
                    out_lines.append(lines[i])
                    i += 1
                    continue
                
                curr_indent = lines[i][:len(lines[i]) - len(lines[i].lstrip())]
                if len(curr_indent) < len(block_indent) and lines[i].strip() != '':
                    break # End of block
                
                # Check for db.row_factory = aiosqlite.Row and REMOVE it because we do it globally
                if 'db.row_factory = aiosqlite.Row' in lines[i]:
                    i += 1
                    continue
                
                # Unindent
                if lines[i].startswith(block_indent):
                    out_lines.append(lines[i][4:])
                else:
                    out_lines.append(lines[i])
                i += 1
            
            continue
            
        out_lines.append(line)
        i += 1

    with open('storage/db.py', 'w') as f:
        f.writelines(out_lines)

if __name__ == '__main__':
    refactor_db()
