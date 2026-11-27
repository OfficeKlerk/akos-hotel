//ИДЗ-4, hotel_observer: наблюдатель - показывает работу всей гостиницы
//наблюдателей может быть сколько угодно, их можно подключать и отключать в любой момент
#define _GNU_SOURCE
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "hotel.h"

//опции наблюдателя
static const opt_t OPTS[] = {
    {'l', "log", "-l FILE   журнал всего, что показано"},
    {0, NULL, NULL},
};

//устанавливает параметр наблюдателя
static void set_opt(char o, const char *v)
{
    (void)o;
    log_open(v);
}

//подключается как наблюдатель и печатает все, что присылает гостиница; Ctrl+C просто отключает наблюдателя
int main(int argc, char **argv)
{
    char *ip;
    char *port;
    parse_opts(argc, argv, OPTS, "Гостиница (задача 12): наблюдатель за всей гостиницей", set_opt, &ip, &port);
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, SIG_DFL); //фоновый процесс мог унаследовать игнорирование SIGINT от оболочки
    int fd = tcp_connect(ip, port);
    if (fd < 0)
    {
        die("гостиница %s:%s недоступна, сначала запустите hotel_server", ip, port);
    }
    linebuf_t in = {.len = 0};
    char line[sizeof in.data];
    if (!recv_line(fd, &in, line, sizeof line) || strncmp(line, "HOTEL ", 6) || send_line(fd, "WATCH") < 0)
    {
        die("по адресу %s:%s отвечает не гостиница", ip, port);
    }
    while (recv_line(fd, &in, line, sizeof line))
    {
        sanitize(line);
        if (!strncmp(line, "BYE ", 4))
        {
            out("Гостиница завершила работу: %s. Наблюдатель отключается\n", line + 4);
            return strstr(line, "аварийн") || strstr(line, "нарушение") ? 1 : 0; //штатно или нет - видно по коду
        }
        out("%s\n", line);
    }
    out("Связь с гостиницей потеряна. Наблюдатель отключается\n"); //соединение закрылось без BYE: сервер упал или сеть оборвалась
    return 1;
}
