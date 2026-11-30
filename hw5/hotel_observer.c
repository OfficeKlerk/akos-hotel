//ИДЗ-5, hotel_observer: наблюдатель - показывает работу всей гостиницы
//наблюдателей может быть сколько угодно, их можно подключать и отключать в любой момент
#define _GNU_SOURCE
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "hotel.h"

//пришел SIGINT/SIGTERM: наблюдатель прощается с гостиницей и уходит
static volatile sig_atomic_t stop;

//обработчик SIGINT/SIGTERM: только отмечает
static void on_signal(int sig)
{
    (void)sig;
    stop = 1;
}

//опции наблюдателя
static const opt_t OPTS[] = {
    {'L', "loss", "-L P      имитация потерь: выбрасывать P% входящих датаграмм, 0..90 (0)"},
    {'l', "log", "-l FILE   журнал всего, что показано"},
    {0, NULL, NULL},
};

//устанавливает параметр наблюдателя
static void set_opt(char o, const char *v)
{
    if (o == 'L')
    {
        g_loss = parse_int("loss", v, 0, 90);
    }
    else
    {
        log_open(v);
    }
}

//подписывается на события гостиницы и печатает все, что она присылает
int main(int argc, char **argv)
{
    char *ip;
    char *port;
    parse_opts(argc, argv, OPTS, "Гостиница (задача 12): наблюдатель за всей гостиницей", set_opt, &ip, &port);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal; //явно: фоновый процесс мог унаследовать игнорирование SIGINT от оболочки
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    chan_t ch;
    if (link_open(&ch, ip, port) < 0)
    {
        die("не удалось создать сокет для %s:%s", ip, port);
    }
    chan_send(&ch, "WATCH");
    char msg[MSG_MAX];
    int dead = 0;
    int r = link_wait(&ch, msg, sizeof msg, 3000, &stop);
    if (r == -2)
    {
        out("Наблюдатель остановлен пользователем до подключения\n");
        return 130;
    }
    if (r != 1)
    {
        die("гостиница %s:%s не отвечает, сначала запустите hotel_server", ip, port);
    }
    if (!strncmp(msg, "BYE ", 4))
    {
        out("Гостиница уже закрывается: %s\n", sanitize(msg + 4));
        return 1;
    }
    if (sscanf(msg, "HOTEL %*d %*d %*d %*d %d", &dead) != 1 || dead <= 0)
    {
        die("по адресу %s:%s ответила не гостиница: \"%.40s\"", ip, port, sanitize(msg));
    }
    g_dead_ms = dead; //тишину считаем так же, как сервер
    for (;;)
    {
        r = link_wait(&ch, msg, sizeof msg, -1, &stop);
        if (r == -2)
        {
            chan_send(&ch, "QUIT");
            link_flush(&ch, 500);
            out("Наблюдатель отключился по просьбе пользователя\n");
            return 0;
        }
        if (r < 0)
        {
            out("Гостиница не отвечает %d мс: связь потеряна. Наблюдатель отключается\n", g_dead_ms); //BYE не было: сервер упал или сеть оборвалась
            return 1;
        }
        sanitize(msg);
        char code[16];
        int n = 0;
        if (sscanf(msg, "BYE %15s %n", code, &n) == 1 && n > 0)
        {
            link_linger(&ch, 300); //подтверждение BYE должно дойти, иначе сервер будет его повторять
            out("Гостиница завершила работу: %s. Наблюдатель отключается\n", msg + n);
            return strcmp(code, "ok") ? 1 : 0; //штатно или нет - видно по коду завершения
        }
        out("%s\n", msg);
    }
}
