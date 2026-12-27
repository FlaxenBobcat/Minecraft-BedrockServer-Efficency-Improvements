# Runs the test build with bots that die, are teleported, change dimension, are kicked and rejoin: verify.sh name bots [more options for load.js]
cd "$(dirname "$0")"
A="difficulty hard;time set midnight;execute at @a run summon zombie ~4 ~ ~4;execute at @a run summon chicken ~2 ~ ~2;execute in nether run tp @a[c=8] 0 70 0;kill @a[c=6];effect @a[c=20] speed 20 3;kill @e[type=chicken];tp @a[c=15] 300 100 300;kick TestBot5;kick TestBot9"
timeout 115 node load.js --name "$1" --bots "$2" --programs 3 --order mix --settle 6 --seconds 15 --join-gap 40 --plugin ../build-verify/endstone_bedrock_threads.so --after "$A" "${@:3}"
grep VERIFY "/opt/srv/runs/$1/server.log" | sort -k2 -n -r | uniq | head -30
