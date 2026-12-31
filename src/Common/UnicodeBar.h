#pragma once

#include <string>
#include <base/types.h>

#define UNICODE_BAR_CHAR_SIZE (strlen("█"))


/** Allows you to draw a unicode-art bar whose width is displayed with a resolution of 1/8 character.
  */
namespace UnicodeBar
{
    double getWidth(double x, double min, double max, double max_width);
    size_t getWidthInBytes(double width);

    /// Writes getWidthInBytes(width) bytes into [dst, dst_end).
    void render(double width, char * dst, const char * dst_end);
    std::string render(double width);
}
