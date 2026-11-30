#!/usr/bin/env bash
#тесты ИДЗ-5: сервер, поток гостей и наблюдатели на одном компьютере через 127.0.0.1 (UDP)
#запуск: make test или ./tests/run_tests.sh из папки hw5

cd "$(dirname "$0")/.." || exit 1
OUT=tests/out
rm -rf "$OUT"
mkdir -p "$OUT"
IP=127.0.0.1
PORT=$((20000 + RANDOM % 20000))
pass=0
fail=0

#группа процессов тестов: все запущенные программы (и гости, порожденные через fork) попадают в нее;
#проверка "процессов не осталось" смотрит только сюда, чужие запуски гостиницы ей не мешают
PG=$(ps -o pgid= -p $$ | tr -d ' ')

#сторож: если что-то зависнет, через 5 минут тесты завершаются, а не висят вечно;
#каждую секунду проверяет, жив ли скрипт, и сам уходит, когда тесты закончились
( for ((t = 0; t < 300; ++t)); do
    sleep 1
    kill -0 $$ 2> /dev/null || exit 0
done
echo "ТАЙМАУТ ТЕСТОВ" > "$OUT/TIMEOUT"
kill -9 -"$PG" ) > /dev/null 2>&1 < /dev/null &
watchdog=$!

#печать результата одной проверки: check "название" команда
check() {
    local name="$1"
    shift
    if "$@"; then
        echo "  ok    $name"
        pass=$((pass + 1))
    else
        echo "  FAIL  $name"
        fail=$((fail + 1))
    fi
}

#сервер в фоне на новом порту: server имя опции...; pid в $srv
#ждем, пока сервер откроет порт: первый запуск свежесобранной программы бывает медленным; занятый порт - берем следующий
server() {
    local name="$1"
    shift
    for ((try = 0; try < 5; ++try)); do
        PORT=$((PORT + 1))
        ./hotel_server "$@" "$IP" "$PORT" > "$OUT/$name.txt" 2>&1 &
        srv=$!
        for ((k = 0; k < 50; ++k)); do
            grep -q "Гостиница открыта" "$OUT/$name.txt" 2> /dev/null && return
            kill -0 $srv 2> /dev/null || break
            sleep 0.1
        done
    done
    echo "  не удалось запустить сервер $name"
}

#ждет, пока в файле появится строка n раз (не дольше 5 с): wait_for файл шаблон n
wait_for() {
    for ((k = 0; k < 50; ++k)); do
        [ "$(grep -c "$2" "$1" 2> /dev/null)" -ge "$3" ] && return
        sleep 0.1
    done
}

#pid процесса гостя, порожденного потоком гостей $1 (ждет до 5 с)
child_of() {
    local c=""
    local k=0
    while [ -z "$c" ] && [ $k -lt 50 ]; do
        c=$(pgrep -P "$1" | head -1)
        [ -z "$c" ] && sleep 0.1
        k=$((k + 1))
    done
    echo "$c"
}

#ждет процесс и кладет его код в $code
finish() {
    { wait "$1"; } 2> /dev/null #без сообщений bash вида "Killed: 9" о процессах, убитых тестом
    code=$?
}

#число из строки итогов, например stat basic "обслужено"
stat() {
    grep -o "$2: [0-9]*" "$OUT/$1.txt" | head -1 | grep -o '[0-9]*$'
}

#порядок, в котором заселялись из очереди
order() {
    grep -o 'передается клиенту [0-9]*' "$OUT/$1.txt" | grep -o '[0-9]*$' | tr '\n' ',' | sed 's/,$//'
}

#обслужено + отказов + прервано = прибыло
balanced() {
    [ $(($(stat "$1" 'обслужено') + $(stat "$1" 'отказов') + $(stat "$1" 'прервано'))) -eq "$(stat "$1" 'прибыло клиентов')" ]
}

#нет нарушений инвариантов
no_violation() {
    ! grep -q "НАРУШЕНИЕ" "$OUT/$1.txt"
}

#не осталось ни одного процесса гостиницы
clean() {
    sleep 0.3
    ! pgrep -g "$PG" -x hotel_server > /dev/null && ! pgrep -g "$PG" -x hotel_client > /dev/null &&
        ! pgrep -g "$PG" -x hotel_observer > /dev/null
}

echo "== обычный прогон: 6 гостей, наблюдатель, журнал"
server basic -r 2 -d 15 -t 100 -l "$OUT/basic.log"
./hotel_observer -l "$OUT/basic-obs.log" "$IP" "$PORT" > "$OUT/basic-obs.txt" 2>&1 &
obs=$!
./hotel_client -n 6 -a 2-6 -s 1-3 -x 3 "$IP" "$PORT" > "$OUT/basic-cl.txt" 2>&1
finish $srv
check "сервер: код 0" [ "$code" -eq 0 ]
check "все 6 прибывших обслужены" [ "$(stat basic 'прибыло клиентов')" = 6 ] && [ "$(stat basic 'обслужено')" = 6 ]
check "инварианты не нарушены" no_violation basic
check "каждые сутки отмечены" [ "$(grep -c 'прожиты сутки' "$OUT/basic.txt")" = "$(stat basic 'прожито номеро-суток')" ]
check "гости видят свои сутки" [ "$(grep -c 'прожиты сутки' "$OUT/basic-cl.txt")" = "$(stat basic 'прожито номеро-суток')" ]
check "итог потока гостей" grep -q "отправлено 6, обслужено 6" "$OUT/basic-cl.txt"
finish $obs
check "наблюдатель: код 0 и итоги" [ "$code" -eq 0 ] && grep -q "ИТОГИ" "$OUT/basic-obs.txt"
check "наблюдатель видит состояние номеров" grep -q "|| занято" "$OUT/basic-obs.txt"
check "журналы сервера и наблюдателя" grep -q "ИТОГИ" "$OUT/basic.log" && grep -q "ИТОГИ" "$OUT/basic-obs.log"
check "процессов не осталось" clean

echo "== плохая сеть: 30% датаграмм теряется в обе стороны"
server loss -r 2 -d 20 -t 100 -L 30 -g 30
./hotel_observer -L 30 "$IP" "$PORT" > "$OUT/loss-obs.txt" 2>&1 &
obs=$!
./hotel_client -n 6 -a 2-6 -s 1-3 -x 3 -L 30 "$IP" "$PORT" > "$OUT/loss-cl.txt" 2>&1
finish $srv
check "сервер: код 0" [ "$code" -eq 0 ]
check "все 6 обслужены, никто не потерян" [ "$(stat loss 'обслужено')" = 6 ] && [ "$(stat loss 'прервано')" = 0 ]
check "сутки не потерялись и не задвоились" [ "$(grep -c 'прожиты сутки' "$OUT/loss.txt")" = "$(stat loss 'прожито номеро-суток')" ] &&
    [ "$(stat loss 'прожито номеро-суток')" = "$(grep -c 'прожиты сутки' "$OUT/loss-cl.txt")" ]
check "потери были, канал повторял" [ "$(grep -o 'потеряно (имитация) [0-9]*' "$OUT/loss.txt" | grep -o '[0-9]*$')" -gt 0 ] &&
    [ "$(grep -o 'из них повторно [0-9]*' "$OUT/loss.txt" | grep -o '[0-9]*$')" -gt 0 ]
finish $obs
check "наблюдатель получил все события по порядку" [ "$code" -eq 0 ] && grep -q "ИТОГИ" "$OUT/loss-obs.txt" &&
    [ "$(grep -c 'прожиты сутки' "$OUT/loss-obs.txt")" = "$(stat loss 'прожито номеро-суток')" ]
check "инварианты не нарушены" no_violation loss

echo "== ограниченная зона ожидания"
server queue -r 1 -q 1 -d 8 -t 50
./hotel_client -n 5 -a 0 -S 3,3,3,3,3 "$IP" "$PORT" > "$OUT/queue-cl.txt" 2>&1
finish $srv
check "есть отказы" [ "$(stat queue 'отказов')" -gt 0 ]
check "баланс клиентов" balanced queue
check "очередь не длиннее 1" [ "$(stat queue 'максимальная длина очереди')" -le 1 ]
check "гости знают об отказе" [ "$(grep -c 'отказано' "$OUT/queue-cl.txt")" = "$(stat queue 'отказов')" ]

echo "== стратегии заселения (сроки 5,3,1,4,2, номер один)"
for st in fifo short long; do
    server "st-$st" -r 1 -p "$st" -d 3 -t 200
    ./hotel_client -n 5 -a 4 -S 5,3,1,4,2 "$IP" "$PORT" > /dev/null 2>&1
    finish $srv
done
check "fifo: 2,3,4,5" [ "$(order st-fifo)" = "2,3,4,5" ]
check "short: 3,5,2,4" [ "$(order st-short)" = "3,5,2,4" ]
check "long: 4,2,5,3" [ "$(order st-long)" = "4,2,5,3" ]

echo "== ограничение по времени, бесконечный поток гостей"
server dur -r 2 -d 12 -t 50
./hotel_client -n 0 -a 6-12 -s 1-2 "$IP" "$PORT" > "$OUT/dur-cl.txt" 2>&1
finish $srv
check "прием закрыт по времени" grep -q "истекла продолжительность" "$OUT/dur.txt"
check "поток гостей остановился сам" grep -q "больше не принимает" "$OUT/dur-cl.txt"
check "после закрытия только отказы" [ "$(sed -n '/Прием новых клиентов прекращен/,$p' "$OUT/dur.txt" | grep -c 'прибыл,')" = \
    "$(sed -n '/Прием новых клиентов прекращен/,$p' "$OUT/dur.txt" | grep -c 'прием закрыт')" ]
check "баланс клиентов" balanced dur

echo "== наблюдатели подключаются и отключаются на ходу"
server obs -r 2 -d 25 -t 100 -w 600
./hotel_observer "$IP" "$PORT" > "$OUT/obs-a.txt" 2>&1 &
oa=$!
./hotel_observer "$IP" "$PORT" > "$OUT/obs-b.txt" 2>&1 &
ob=$!
./hotel_observer "$IP" "$PORT" > "$OUT/obs-d.txt" 2>&1 &
od=$!
./hotel_client -n 8 -a 4-8 -s 1-3 -x 5 "$IP" "$PORT" > /dev/null 2>&1 &
cl=$!
sleep 0.8
kill -INT $oa
kill -9 $od
finish $od
sleep 0.5
./hotel_observer "$IP" "$PORT" > "$OUT/obs-c.txt" 2>&1 &
oc=$!
finish $cl
finish $srv
check "сервер: код 0" [ "$code" -eq 0 ]
check "было два наблюдателя сразу" grep -q "наблюдателей: 2" "$OUT/obs.txt"
check "было три наблюдателя сразу" grep -q "наблюдателей: 3" "$OUT/obs.txt"
check "сервер заметил оба отключения (Ctrl+C и kill -9)" [ "$(grep -c "Наблюдатель .* отключился" "$OUT/obs.txt")" = 2 ]
finish $oa
check "наблюдатель A попрощался по Ctrl+C, код 0" [ "$code" -eq 0 ] && grep -q "по просьбе пользователя" "$OUT/obs-a.txt"
check "все обслужены, несмотря на смену наблюдателей" [ "$(stat obs 'обслужено')" = 8 ]
check "новый наблюдатель получил текущее состояние" grep -q "^Сейчас: занято" "$OUT/obs-c.txt"
finish $ob
check "наблюдатель B: код 0 и итоги" [ "$code" -eq 0 ] && grep -q "ИТОГИ" "$OUT/obs-b.txt"
finish $oc
check "наблюдатель C: код 0 и итоги" [ "$code" -eq 0 ] && grep -q "ИТОГИ" "$OUT/obs-c.txt"

echo "== обрыв связи с гостем и восстановление"
server drop -r 2 -d 10 -t 100 -w 500 -g 20
./hotel_client -n 3 -a 2 -S 3,2,4 -k 1 "$IP" "$PORT" > "$OUT/drop-cl.txt" 2>&1
finish $srv
check "сервер заметил обрыв" [ "$(grep -c 'Связь с клиентом .* потеряна' "$OUT/drop.txt")" = 3 ]
check "все трое вернулись" [ "$(stat drop 'восстановлений связи')" = 3 ]
check "сутки не потерялись: 9 номеро-суток" [ "$(stat drop 'прожито номеро-суток')" = 9 ]
check "все обслужены" [ "$(stat drop 'обслужено')" = 3 ]

echo "== kill -9 гостя: место держится льготный срок, затем освобождается"
server kill -r 1 -d 10 -g 1 -t 100 -w 500
./hotel_client -S 6 "$IP" "$PORT" > /dev/null 2>&1 &
cl=$!
wait_for "$OUT/kill.txt" "назначает" 1
kill -9 "$(child_of $cl)"
finish $cl
finish $srv
check "номер освобожден после льготного срока" grep -q "не вернулся за 1 сут., номер 1 освобожден" "$OUT/kill.txt"
check "прервано 1, код 0" [ "$(stat kill 'прервано')" = 1 ] && [ "$code" -eq 0 ]

echo "== Ctrl+C гостя: уходит сразу и предупреждает гостиницу"
server quit -r 1 -d 10 -t 100
./hotel_client -S 9 "$IP" "$PORT" > "$OUT/quit-cl.txt" 2>&1 &
cl=$!
wait_for "$OUT/quit-cl.txt" "заселился" 1
kill -INT "$(child_of $cl)"
finish $cl
finish $srv
check "сервер: прервал проживание" grep -q "прервал проживание" "$OUT/quit.txt"
check "поток гостей: прервано 1" grep -q "прервано 1" "$OUT/quit-cl.txt"

echo "== одно Ctrl+C сервера: прием закрыт, проживающие дообслужены"
server int1 -r 1 -t 100
./hotel_observer "$IP" "$PORT" > "$OUT/int1-obs.txt" 2>&1 &
obs=$!
./hotel_client -n 2 -a 0 -S 2,2 "$IP" "$PORT" > "$OUT/int1-cl.txt" 2>&1 &
cl=$!
wait_for "$OUT/int1.txt" "прибыл," 2
kill -INT $srv
finish $srv
check "код 0" [ "$code" -eq 0 ]
check "оба гостя дожили срок" [ "$(stat int1 'обслужено')" = 2 ]
finish $obs
check "наблюдатель завершился сам" [ "$code" -eq 0 ] && grep -q "завершила работу" "$OUT/int1-obs.txt"
finish $cl

echo "== два Ctrl+C сервера: все клиенты завершаются корректно"
server int2 -r 1 -t 100 -w 500
./hotel_observer "$IP" "$PORT" > "$OUT/int2-obs.txt" 2>&1 &
obs=$!
./hotel_client -n 3 -a 0 -S 20,20,20 "$IP" "$PORT" > "$OUT/int2-cl.txt" 2>&1 &
cl=$!
wait_for "$OUT/int2.txt" "прибыл," 3
kill -INT $srv
sleep 0.2
kill -INT $srv
finish $srv
check "код 130 и итоги" [ "$code" -eq 130 ] && grep -q "ИТОГИ" "$OUT/int2.txt"
finish $cl
check "все 3 гостя узнали о закрытии" grep -q "гостиница закрыта/недоступна 3" "$OUT/int2-cl.txt"
finish $obs
check "наблюдатель узнал об аварийной остановке, код 1" grep -q "аварийное завершение" "$OUT/int2-obs.txt" && [ "$code" -eq 1 ]
check "процессов не осталось" clean

echo "== kill -9 сервера: гости пытаются вернуться и уходят"
server crash -r 1 -t 100 -g 1 -w 500
./hotel_client -n 2 -a 0 -S 20,20 "$IP" "$PORT" > "$OUT/crash-cl.txt" 2>&1 &
cl=$!
wait_for "$OUT/crash-cl.txt" "заселился\|ждет в очереди" 2
kill -9 $srv
finish $cl
check "гости заметили обрыв и ушли" [ "$(grep -c 'гостиница недоступна, клиент уходит' "$OUT/crash-cl.txt")" = 2 ]
check "процессов не осталось" clean

echo "== мусор вместо протокола не ломает сервер"
server junk -r 1 -d 100 -t 100 -w 500
#send_dg датаграммы...: отправить датаграммы с одного сокета (одна сессия), дать серверу их прочитать
send_dg() {
    exec 3> "/dev/udp/$IP/$PORT"
    for d in "$@"; do
        printf '%s' "$d" >&3
        sleep 0.05
    done
    exec 3>&-
}
send_dg 'просто мусор без заголовка' 'H12 1 X 0 0 GUEST 1'
send_dg 'H12 101 D 0 0 HELLO'
send_dg 'H12 102 D 0 0 DAY 1'
send_dg 'H12 103 D 0 0 GUEST 1' 'H12 103 D 1 0 DAY 5'
send_dg 'H12 104 D 0 0 GUEST 3' 'H12 104 D 1 0 DAY 01'
send_dg 'H12 105 D 0 0 RESUME 1 12345'
send_dg 'H12 106 D 7 0 GUEST 2'
send_dg 'H12 107 D 0 0 WATCH' 'H12 107 D 0 0 WATCH' 'H12 107 D 1 0 QUIT'
send_dg 'H12 108 D 0 0 HELLO' 'H12 108 D 0 0 HELLO'
./hotel_client -S 1 "$IP" "$PORT" > /dev/null 2>&1
finish $srv
check "пять нарушений протокола замечены, запоздавший дубль закрытой сессии не открыл ее заново" \
    [ "$(grep -c 'нарушение протокола' "$OUT/junk.txt")" = 5 ]
check "сутки нельзя промотать" grep -q 'нарушение протокола ("DAY 01")' "$OUT/junk.txt"
check "датаграммы без заголовка и середина чужой сессии отброшены" [ "$(grep -c 'прибыл,' "$OUT/junk.txt")" = 3 ]
check "дубль WATCH не создал второго наблюдателя" [ "$(grep -c 'Наблюдатель .* подключился' "$OUT/junk.txt")" = 1 ] &&
    grep -q "Наблюдатель .* отключился (наблюдателей: 0)" "$OUT/junk.txt"
check "RESUME с неверным секретом не принят" [ "$(stat junk 'восстановлений связи')" = 0 ]
check "честный гость обслужен" [ "$(stat junk 'обслужено')" = 1 ] && [ "$(stat junk 'прервано')" = 2 ]
check "код 0, инварианты целы" [ "$code" -eq 0 ] && no_violation junk

echo "== конфигурационные файлы"
server conf -c tests/server.conf
./hotel_client -c tests/clients.conf "$IP" "$PORT" > /dev/null 2>&1
finish $srv
check "параметры из файла применены" grep -q "Номеров 2, очередь 3, стратегия short, прием 10 сут." "$OUT/conf.txt"
check "6 гостей, баланс сходится" [ "$(stat conf 'прибыло клиентов')" = 6 ] && balanced conf

echo "== неверные данные"
for args in "-r 0" "-r 65" "-p lifo" "-t 5" "-c tests/bad.conf" "-c tests/nofile.conf"; do
    ./hotel_server $args "$IP" 1 > /dev/null 2>&1
    check "сервер $args: код 2" [ $? -eq 2 ]
done
./hotel_server 127.0.0.1 > /dev/null 2>&1
check "сервер без порта: код 2" [ $? -eq 2 ]
./hotel_server 300.1.1.1 5000 > /dev/null 2>&1
check "сервер с неверным IP: код 2" [ $? -eq 2 ]
server busy -t 100
./hotel_server "$IP" "$PORT" > "$OUT/busy2.txt" 2>&1
check "занятый порт: код 2 и понятная ошибка" [ $? -eq 2 ] && grep -q "не удалось открыть порт" "$OUT/busy2.txt"
kill -INT $srv
finish $srv
PORT=$((PORT + 1))
./hotel_client "$IP" "$PORT" > "$OUT/noserver.txt" 2>&1
check "поток гостей без сервера: код 2 и подсказка" [ $? -eq 2 ] && grep -q "сначала запустите hotel_server" "$OUT/noserver.txt"
./hotel_observer "$IP" "$PORT" > /dev/null 2>&1
check "наблюдатель без сервера: код 2" [ $? -eq 2 ]
./hotel_client -s 5-2 "$IP" "$PORT" > /dev/null 2>&1
check "гость с неверным сроком: код 2" [ $? -eq 2 ]
./hotel_client -x abc "$IP" "$PORT" > /dev/null 2>&1
check "поток гостей с нечисловым seed: код 2" [ $? -eq 2 ]
check "процессов не осталось" clean

kill $watchdog 2> /dev/null
echo
echo "пройдено: $pass, провалено: $fail"
[ "$fail" -eq 0 ]
