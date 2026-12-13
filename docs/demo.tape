# The README animation: `vhs docs/demo.tape` (https://github.com/charmbracelet/vhs) writes docs/demo.gif.
# Needs the compose demo running (`docker compose up -d --build`) and the client built (client/target/release/bloom).
Output docs/demo.gif

Set Shell "bash"
Set FontSize 17
Set Width 1060
Set Height 620
Set Padding 22
Set Theme "Catppuccin Mocha"
Set TypingSpeed 35ms
Set WindowBar Colorful

Hide
Type "export PS1='\[\e[1;32m\]$ \[\e[0m\]' BLOOM_URL=http://127.0.0.1:38711 BLOOM_TOKEN_FILE=$PWD/deploy/demo.token PATH=$PWD/client/target/release:$PATH"
Enter
Type "cd $(mktemp -d) && mkdir main exp && (bloom demo delete-volume --yes; bloom demo commit main init) >/dev/null 2>&1; clear"
Enter
Sleep 3s
Show

Type "# a Bloom volume mounts like a directory"
Enter
Type "bloom demo mount main"
Enter
Sleep 1.5s
Type "echo '# my project' > main/README.md"
Enter
Type "bloom umount main && bloom demo commit main 'first version'"
Enter
Sleep 2s

Type "# a branch is an instant copy of the whole tree"
Enter
Type "bloom demo branch main experiment"
Enter
Sleep 1s
Type "bloom demo mount exp --branch experiment"
Enter
Sleep 1.5s
Type "echo 'a new idea' > exp/idea.md && ls exp"
Enter
Sleep 1.5s
Type "bloom umount exp && bloom demo diff main experiment"
Enter
Sleep 2s

Type "# merge it back, like git"
Enter
Type "bloom demo merge experiment main"
Enter
Sleep 1.5s
Type "bloom demo mount main && ls main"
Enter
Sleep 4s

Hide
Type "bloom umount main"
Enter
Sleep 1s
